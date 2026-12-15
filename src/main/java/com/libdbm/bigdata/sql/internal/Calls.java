package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.ArrowFormat;
import com.libdbm.bigdata.format.avro.AvroFormat;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVScan;
import com.libdbm.bigdata.format.csv.Dialect;
import com.libdbm.bigdata.format.dataset.DatasetOptions;
import com.libdbm.bigdata.format.dataset.DatasetScan;
import com.libdbm.bigdata.format.delta.DeltaFormat;
import com.libdbm.bigdata.format.iceberg.IcebergFormat;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONScan;
import com.libdbm.bigdata.format.parquet.ParquetFormat;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.expression.Functions;
import com.libdbm.bigdata.sql.internal.expression.PhysicalLiteralExpression;
import com.libdbm.bigdata.sql.internal.planner.Converter;
import com.libdbm.bigdata.sql.internal.planner.PhysicalPlanBuilder;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Relation;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;

/**
 * The table functions a {@code FROM} entry calls ({@link Relation.Call}): the series functions and {@code unnest}, made
 * by the plan, and the {@code read_*} functions, each reading files in its format with the call's options, registered
 * before the plan as a quoted path is.
 */
public final class Calls {

    /**
     * The functions there are, by name.
     */
    public static final SortedSet<String> NAMES = new TreeSet<>(
            List.of("generate_series", "range", "read_arrow", "read_avro",
                    "read_csv", "read_csv_auto", "read_json", "read_json_auto", "read_parquet", "unnest"));

    /**
     * The message for an {@code unnest} of anything but one LIST, STRUCT or MAP: INVALID.
     */
    public static final String SINGLE = "unnest requires a single list as input";

    /**
     * The options DuckDB's {@code read_*} functions take that this engine does not.
     */
    private static final Set<String> UNREAD = Set.of("allow_quoted_nulls", "auto_type_candidates", "buffer_size",
            "column_types", "compression", "dtypes", "files_to_sniff", "force_not_null", "hive_types",
            "hive_types_autocast", "normalize_names", "parallel", "rejects_limit", "rejects_scan", "rejects_table",
            "store_rejects", "strict_mode", "thousands", "types");

    /**
     * The options of {@code read_csv} this engine takes, beside the dataset's.
     */
    private static final List<String> CSV = List.of("all_varchar", "auto_detect", "column_names", "columns",
            "comment", "date_format", "dateformat", "decimal_separator", "delim", "encoding", "escape", "header",
            "ignore_errors", "max_line_size", "maximum_line_size", "names", "new_line", "null", "null_padding",
            "nullstr", "quote", "sample_size", "sep", "skip", "timestamp_format", "timestampformat");

    /**
     * The names of the string type a {@code columns} type may be written as.
     */
    private static final Set<String> STRINGS = Set.of("VARCHAR", "TEXT", "STRING", "CHAR", "BPCHAR", "NVARCHAR");

    private Calls() {
    }

    /**
     * Whether the plan makes the rows of {@code name}: a series function, {@code range} or {@code generate_series},
     * or {@code unnest}. Any other is read from files.
     *
     * @param name the function's name
     * @return whether the plan makes its rows
     */
    public static boolean made(final String name) {
        return name.equals("range") || name.equals("generate_series") || name.equals("unnest");
    }

    /**
     * The message for a series function called with arguments of {@code types}, which none of its forms takes.
     *
     * @param name  the function's name
     * @param types the arguments' types
     * @return the message
     */
    public static String unmatched(final String name, final List<DataType> types) {
        return "No function matches " + name + "(" + String.join(", ", types.stream()
                .map(type -> type == null ? "NULL" : Functions.sql(Field.of("", type))).toList()) + "); " + name
                + " takes BIGINT arguments, (stop), (start, stop) or (start, stop, step), or TIMESTAMP (start, stop, "
                + "step) with an INTERVAL step";
    }

    /**
     * Whether {@code call} names a function there is.
     *
     * @param call the call
     * @return Ok, or an Err of kind INVALID naming the functions there are
     */
    public static Result<Void, ErrorDetails> known(final Relation.Call call) {
        if (NAMES.contains(call.name())) {
            return Result.ok(null);
        }
        return Result.fail(Kind.INVALID, "Unknown table function " + call.name() + "; the table functions are "
                + String.join(", ", NAMES));
    }

    /**
     * What a {@code read_*} call reads, its values folded.
     *
     * @param name     the function's name
     * @param paths    the paths, globs or directories, as written, in order
     * @param hive     whether {@code key=value} directories are columns ({@code hive_partitioning})
     * @param union    {@code union_by_name}, taken with no effect: the dataset reader unites the files' schemas by name
     *                 for both values
     * @param filename the name of the column holding each file's path, or null for none ({@code filename})
     * @param options  the function's own options, by name, their values folded
     */
    public record Read(String name, List<String> paths, boolean hive, boolean union, String filename,
            Map<String, Object> options) {

        /**
         * Copies the paths and options.
         *
         * @param name     the function's name
         * @param paths    the paths
         * @param hive     whether directories are columns
         * @param union    whether schemas unite by name
         * @param filename the path column, or null
         * @param options  the function's own options
         */
        public Read {
            paths = List.copyOf(paths);
            options = Collections.unmodifiableMap(new LinkedHashMap<>(options));
        }
    }

    /**
     * The values of the {@code read_*} call {@code call} folded, as DuckDB 1.5.5 reads them: one path, glob or
     * directory, or a list of them, then options. The dataset options are {@code hive_partitioning} (TRUE by default),
     * {@code union_by_name} (FALSE) and {@code filename} (FALSE, TRUE for a column {@code filename}, or the
     * column's name); a format's own options are kept for it. A value that does not fold to a constant is INVALID.
     *
     * @param call    the call
     * @param options the engine's settings, under which the values fold
     * @return what the call reads, or an Err of kind INVALID, or UNSUPPORTED for an option DuckDB takes and this
     * engine does not
     */
    public static Result<Read, ErrorDetails> read(final Relation.Call call, final EngineOptions options) {
        final var name = call.name();
        if (call.arguments().size() != 1) {
            return invalid(name, "takes one path, or a list of paths, before its options");
        }
        var hive = true;
        var union = false;
        String filename = null;
        final var others = new LinkedHashMap<String, Object>();
        for (final var entry : call.options().entrySet()) {
            final var option = entry.getKey();
            final var folded = fold(entry.getValue(), options);
            if (folded.isEmpty()) {
                return invalid(name, option + " takes a constant");
            }
            final var value = folded.get();
            switch (option) {
                case "hive_partitioning" -> hive = Malformed.unwrap(flag(name, option, value));
                case "union_by_name" -> union = Malformed.unwrap(flag(name, option, value));
                case "filename" -> {
                    if (value instanceof String column) {
                        if (column.isEmpty()) {
                            return invalid(name, "filename takes a column name");
                        }
                        filename = column;
                    } else {
                        filename = Malformed.unwrap(flag(name, option, value)) ? "filename" : null;
                    }
                }
                default -> {
                    if (!name.equals("read_parquet") && !name.equals("read_arrow")) {
                        others.put(option, value);
                    } else if (name.equals("read_parquet") && UNREAD.contains(option)) {
                        return Result.fail(Kind.UNSUPPORTED, name + " does not take the option " + option
                                + "; it takes hive_partitioning, union_by_name and filename");
                    } else {
                        return invalid(name, "no option " + option
                                + "; it takes hive_partitioning, union_by_name and filename");
                    }
                }
            }
        }
        final var folded = fold(call.arguments().getFirst(), options);
        if (folded.isEmpty()) {
            return invalid(name, "takes a constant path");
        }
        final List<String> paths = switch (folded.get()) {
            case String path -> List.of(path);
            case List<?> list when !list.isEmpty() && list.stream().allMatch(String.class::isInstance) -> list
                    .stream().map(String.class::cast).toList();
            default -> null;
        };
        if (paths == null) {
            return invalid(name, "takes a path, or a list of paths");
        }
        return Result.ok(new Read(name, paths, hive, union, filename, others));
    }

    /**
     * Register in {@code scope}, under the call's key, the table the {@code read_*} call {@code call} reads: each
     * path resolved as a quoted path in SQL is. One file with no {@code filename} column is scanned as itself, in the
     * function's format whatever its extension; anything else is a dataset of the paths in order, each directory or
     * glob listing the format's files alone, a table among them refused.
     *
     * @param scope   the catalog to register in
     * @param call    the call
     * @param options the engine's settings
     * @return Ok, or an Err as {@link #read} or the reader gives it: INVALID for an unknown name, CORRUPT naming a
     * file the format cannot read, UNSUPPORTED for paths in two storages
     */
    public static Result<Void, ErrorDetails> register(final Catalog scope, final Relation.Call call,
            final EngineOptions options) {
        Malformed.unwrap(known(call));
        final var read = Malformed.unwrap(read(call, options));
        final var format = Malformed.unwrap(format(read));
        final var targets = new ArrayList<Sources.Target>();
        for (final var path : read.paths()) {
            targets.add(Malformed.unwrap(Sources.resolve(path, options)));
        }
        final var target = targets.getFirst();
        if (targets.stream().anyMatch(other -> other.storage() != target.storage())) {
            return Result.fail(Kind.UNSUPPORTED, read.name() + " reads the files of one storage; its paths name more");
        }
        final var opened = Malformed.caught(() -> Sources.read(call.key(), target, read.name(),
                () -> open(targets, read, format, options)));
        // A file the format cannot read is named, as the reader may not name it.
        final var path = read.paths().getFirst();
        if (opened instanceof Err<?, ErrorDetails>(var error) && error.kind() == Kind.CORRUPT && read.paths()
                .size() == 1 && !error.message().contains(path)) {
            return Result.fail(Kind.CORRUPT, read.name() + ": " + path + ": " + error.message());
        }
        final var change = Malformed.unwrap(opened);
        change.accept(scope);
        return Result.ok(null);
    }

    /**
     * The format the {@code read_*} call {@code read} reads, with its own options.
     */
    private static Result<Format, ErrorDetails> format(final Read read) {
        return switch (read.name()) {
            case "read_parquet" -> Result.ok(new ParquetFormat());
            case "read_arrow" -> Result.ok(new ArrowFormat());
            case "read_avro" -> avro(read.name(), read.options()).map(_ -> new AvroFormat());
            case "read_csv",
                    "read_csv_auto" -> csv(read.name(), read.options()).map(
                            options -> Boolean.FALSE.equals(read.options().get("auto_detect")) ? new Delimited(options)
                                    : new Sniffing(options, hints(read.options(), options), null));
            default -> json(read.name(), read.options());
        };
    }

    /**
     * Whether the folded {@code options} of the {@code read_avro} call {@code name}, other than the dataset's, are
     * ones it takes: {@code timestamps}, {@code 'spec'} or {@code 'duckdb'} in any case. The two differ only in whether
     * a plain timestamp is marked local or UTC, and a TIMESTAMP here carries no zone, so the option has no effect on
     * the values. {@code hive_types} and {@code hive_types_autocast} are UNSUPPORTED; any other name, or another
     * value, is INVALID.
     */
    private static Result<Void, ErrorDetails> avro(final String name, final Map<String, Object> options) {
        final var taken = "hive_partitioning, union_by_name, filename, timestamps";
        for (final var entry : options.entrySet()) {
            final var option = entry.getKey();
            final var value = entry.getValue();
            switch (option) {
                case "timestamps" -> {
                    final var given = value instanceof String text ? text.toLowerCase(Locale.ROOT) : null;
                    if (!"spec".equals(given) && !"duckdb".equals(given)) {
                        return invalid(name, option + " takes 'spec' or 'duckdb', not " + value);
                    }
                }
                case "hive_types", "hive_types_autocast" -> {
                    return Result.fail(Kind.UNSUPPORTED, name + " does not take the option " + option + "; it takes "
                            + taken);
                }
                default -> {
                    return invalid(name, "no option " + option + "; it takes " + taken);
                }
            }
        }
        return Result.ok(null);
    }

    /**
     * The options of DuckDB's {@code read_json} that this engine does not take.
     */
    private static final Set<String> UNREAD_JSON = Set.of("auto_detect", "columns", "compression",
            "convert_strings_to_integers", "date_format", "dateformat", "field_appearance_threshold", "hive_types",
            "hive_types_autocast", "map_inference_threshold", "maximum_depth", "maximum_sample_files", "records",
            "timestamp_format", "timestampformat");

    /**
     * The JSON format of the {@code read_json} call {@code name}, from its folded {@code options} other than the
     * dataset's, as {@link #csv} reads {@code read_csv}'s: {@code format} ({@code auto}, {@code newline_delimited} or
     * {@code nd}, {@code array}), {@code sample_size}, {@code ignore_errors} and {@code maximum_object_size}.
     */
    private static Result<Format, ErrorDetails> json(final String name, final Map<String, Object> options) {
        return Malformed.capture(() -> {
            final var builder = JSONOptions.builder();
            Boolean lined = null;
            for (final var entry : options.entrySet()) {
                final var option = entry.getKey();
                final var value = entry.getValue();
                switch (option) {
                    case "format" -> lined = switch (String.valueOf(value)) {
                        case "auto" -> null;
                        case "newline_delimited", "nd" -> true;
                        case "array" -> false;
                        case "unstructured" -> throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, name
                                + ": format unstructured is not supported; it takes auto, newline_delimited and "
                                + "array"));
                        default -> throw failure(name, "format takes auto, newline_delimited, nd or array, not "
                                + value);
                    };
                    case "sample_size" -> {
                        if (value instanceof Number rows && rows.longValue() == -1) {
                            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, name + ": " + option
                                    + " = -1 (the whole file) is not supported yet"));
                        }
                        if (!(value instanceof Number rows) || rows.longValue() <= 0
                                || rows.longValue() > Integer.MAX_VALUE) {
                            throw failure(name, option + " takes a count of records above 0, or -1");
                        }
                        builder.sample(rows.intValue());
                    }
                    case "ignore_errors" -> builder.strict(!Malformed.unwrap(flag(name, option, value)));
                    case "maximum_object_size" -> {
                        if (!(value instanceof Number size) || size.longValue() <= 0
                                || size.longValue() > Integer.MAX_VALUE) {
                            throw failure(name, option + " takes a size above 0");
                        }
                        builder.maxRecordBytes(size.intValue());
                    }
                    default -> {
                        final var taken = "hive_partitioning, union_by_name, filename, format, sample_size, "
                                + "ignore_errors, maximum_object_size";
                        if (UNREAD_JSON.contains(option)) {
                            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, name + " does not take the option "
                                    + option + "; it takes " + taken));
                        }
                        throw failure(name, "no option " + option + "; it takes " + taken);
                    }
                }
            }
            return new Lined(name, builder.build(), lined);
        });
    }

    /**
     * JSON read with {@code options}, whatever the context; a file of the layout {@code lined} does not name is
     * INVALID, the reader reading the layout from the content.
     *
     * @param name    the function's name
     * @param options the reader's options
     * @param lined   true for one object a line, false for an array, null for either
     */
    private record Lined(String name, JSONOptions options, Boolean lined) implements Format {

        /**
         * The most of a file read to tell its layout.
         */
        private static final int PREFIX = 1 << 20;

        @Override
        public String name() {
            return "json";
        }

        @Override
        public Set<String> extensions() {
            return Set.of("json", "jsonl", "ndjson");
        }

        @Override
        public Result<Scan, ErrorDetails> open(final Storage storage, final Location location,
                final Context context) {
            if (lined != null) {
                final var checked = layout(storage, location);
                if (!checked.ok()) {
                    return checked.cast();
                }
            }
            return Result.ok(JSONScan.of(storage, location, options));
        }

        /**
         * Whether the file starts in the layout {@link #lined} names: {@code [} for an array, a whole object on the
         * first line for one object a line.
         */
        private Result<Void, ErrorDetails> layout(final Storage storage, final Location location) {
            final var opened = storage.open(location);
            if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
                return opened.cast();
            }
            try (input) {
                final var read = input.read(0, (int) Math.min(input.length(), PREFIX));
                if (!(read instanceof Ok<byte[], ErrorDetails>(var bytes))) {
                    return read.cast();
                }
                final var text = new String(bytes, StandardCharsets.UTF_8).strip();
                final var end = text.indexOf('\n');
                final var first = (end < 0 ? text : text.substring(0, end)).strip();
                final var held = lined ? first.startsWith("{") && first.endsWith("}") : text.startsWith("[");
                if (!held) {
                    return Result.fail(Kind.INVALID, name + ": Expected " + (lined ? "one object a line" : "an array")
                            + " for format " + (lined ? "newline_delimited" : "array") + " in " + location);
                }
                return Result.ok(null);
            }
        }
    }

    /**
     * The parts of the dialect the {@code read_csv} call fixes: those its {@code options} name, as {@code csv}
     * read them; the rest are detected.
     */
    private static Dialect hints(final Map<String, Object> options, final CSVOptions csv) {
        final var delimited = options.containsKey("delim") || options.containsKey("sep");
        return new Dialect(delimited ? csv.delimiter() : null, options.containsKey("quote") ? csv.quote() : null,
                options.containsKey("escape") ? csv.escape() : null,
                options.containsKey("header") ? csv.header() : null);
    }

    /**
     * CSV read with {@code options}, whatever the context.
     */
    private record Delimited(CSVOptions options) implements Format {

        @Override
        public String name() {
            return "csv";
        }

        @Override
        public Set<String> extensions() {
            return Set.of("csv");
        }

        @Override
        public Result<Scan, ErrorDetails> open(final Storage storage, final Location location,
                final Context context) {
            return Result.ok(CSVScan.builder(storage, location).options(options).build());
        }
    }

    /**
     * The {@link CSVOptions} of the {@code read_csv} call {@code name}, from its folded {@code options} other than the
     * dataset's, under DuckDB 1.5.5's names. {@code names} and {@code column_names} are checked here and applied by
     * the plan ({@link #names}); {@code auto_detect = false} reads with these options alone, and otherwise the
     * dialect and header the options leave out are sniffed. A DuckDB option this engine does not
     * take is UNSUPPORTED, naming those it takes; any other name, or a value of the wrong kind, is INVALID.
     *
     * @param name    the function's name
     * @param options the options, their values folded
     * @return the options, or the Err
     */
    static Result<CSVOptions, ErrorDetails> csv(final String name, final Map<String, Object> options) {
        return Malformed.capture(() -> {
            final var builder = CSVOptions.builder();
            for (final var entry : options.entrySet()) {
                final var option = entry.getKey();
                final var value = entry.getValue();
                switch (option) {
                    case "delim", "sep" -> builder.delimiter(text(name, option, value));
                    case "quote" -> builder.quote(text(name, option, value));
                    case "escape" -> builder.escape(text(name, option, value));
                    case "new_line" -> {
                        // The reader ends a line at any of the three.
                        final var line = text(name, option, value);
                        if (!Set.of("\\n", "\\r", "\\r\\n", "\n", "\r", "\r\n").contains(line)) {
                            throw failure(name, option + " takes \\n, \\r or \\r\\n, not " + line);
                        }
                    }
                    case "header" -> builder.header(Malformed.unwrap(flag(name, option, value)));
                    case "nullstr", "null" -> builder.nulls(Set.copyOf(texts(name, option, value)));
                    case "skip" -> builder.skipRows(count(name, option, value));
                    case "sample_size" -> {
                        if (value instanceof Number rows && rows.longValue() == -1) {
                            builder.sample(Integer.MAX_VALUE);
                        } else if (value instanceof Number rows && rows.longValue() > 0
                                && rows.longValue() <= Integer.MAX_VALUE) {
                            builder.sample(rows.intValue());
                        } else {
                            throw failure(name, option + " takes a count of rows above 0, or -1");
                        }
                    }
                    case "auto_detect" -> Malformed.unwrap(flag(name, option, value));
                    case "all_varchar" -> builder.infer(!Malformed.unwrap(flag(name, option, value)));
                    case "dateformat", "date_format" -> builder.date(strftime(name, option, text(name, option,
                            value)));
                    case "timestampformat", "timestamp_format" -> builder.timestamp(strftime(name, option, text(name,
                            option, value)));
                    case "decimal_separator" -> builder.decimal(text(name, option, value));
                    case "columns" -> builder.schema(schema(name, value));
                    case "names", "column_names" -> texts(name, option, value);
                    case "ignore_errors" -> builder.strict(!Malformed.unwrap(flag(name, option, value)));
                    case "max_line_size", "maximum_line_size" -> builder.maxRecordBytes(count(name, option, value));
                    case "null_padding" -> builder.ragged(Malformed.unwrap(flag(name, option, value)));
                    case "comment" -> builder.comment(text(name, option, value));
                    case "encoding" -> {
                        final var encoding = text(name, option, value).toLowerCase(Locale.ROOT);
                        if (!encoding.equals("utf-8") && !encoding.equals("utf8")) {
                            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, name + ": " + option + " "
                                    + encoding + " is not supported; it reads utf-8"));
                        }
                    }
                    default -> {
                        final var taken = "hive_partitioning, union_by_name, filename, " + String.join(", ", CSV);
                        if (UNREAD.contains(option)) {
                            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, name + " does not take the option "
                                    + option + "; it takes " + taken));
                        }
                        throw failure(name, "no option " + option + "; it takes " + taken);
                    }
                }
            }
            // The reader checks the options it is given.
            return builder.build();
        });
    }

    /**
     * The column names the {@code read_csv} call {@code call} gives in {@code names} or {@code column_names}, which
     * rename its leading columns as an alias's column list does; empty for none or another function.
     *
     * @param call the call
     * @return the names
     */
    public static List<String> names(final Relation.Call call) {
        if (!call.name().startsWith("read_csv")) {
            return List.of();
        }
        for (final var option : List.of("names", "column_names")) {
            final var written = call.options().get(option);
            if (written != null) {
                return fold(written, EngineOptions.defaults()).map(value -> texts(call.name(), option, value))
                        .orElse(List.of());
            }
        }
        return List.of();
    }

    /**
     * The pattern {@link CSVOptions#date} takes for the strftime {@code text} of {@code option}: {@code %Y},
     * {@code %m}, {@code %d}, {@code %H}, {@code %M}, {@code %S} and {@code %%}, any other character literal. Another
     * code is UNSUPPORTED.
     */
    static String strftime(final String name, final String option, final String text) {
        final var out = new StringBuilder();
        for (var i = 0; i < text.length(); i++) {
            final var character = text.charAt(i);
            if (character == '%' && i + 1 < text.length()) {
                final var code = text.charAt(++i);
                out.append(switch (code) {
                    case 'Y' -> "yyyy";
                    case 'm' -> "MM";
                    case 'd' -> "dd";
                    case 'H' -> "HH";
                    case 'M' -> "mm";
                    case 'S' -> "ss";
                    case '%' -> "%";
                    default -> throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, name + ": " + option
                            + " does not take %" + code + "; it takes %Y, %m, %d, %H, %M, %S and %%"));
                });
            } else if (character == '\'') {
                out.append("''");
            } else if (Character.isLetter(character)) {
                // A run of letters is quoted as one: adjacent quoted letters would read as an escaped quote.
                var end = i;
                while (end + 1 < text.length() && Character.isLetter(text.charAt(end + 1))) {
                    end++;
                }
                out.append('\'').append(text, i, end + 1).append('\'');
                i = end;
            } else {
                out.append(character);
            }
        }
        return out.toString();
    }

    /**
     * The schema of a {@code columns} STRUCT {@code value}, each key a column and its value the column's type name.
     */
    private static Schema schema(final String name, final Object value) {
        if (!(value instanceof Map<?, ?> members) || members.isEmpty()) {
            throw failure(name, "columns takes a STRUCT of column names to type names");
        }
        final var fields = new ArrayList<Field>();
        for (final var member : members.entrySet()) {
            final var column = String.valueOf(member.getKey());
            if (!(member.getValue() instanceof String type)) {
                throw failure(name, "columns: the type of " + column + " is not a type name");
            }
            final var field = Converter.field(column, type, true);
            // The engine reads an unknown type name as VARCHAR; a column must name a type.
            final var base = type.strip().toUpperCase(Locale.ROOT).replaceAll("\\s*\\(.*\\)$", "");
            if (!(field instanceof Ok<Field, ErrorDetails>(var made)) || made.type() == DataType.STRING
                    && !STRINGS.contains(base)) {
                throw failure(name, "columns: no type " + type);
            }
            fields.add(made);
        }
        return new Schema(fields);
    }

    private static String text(final String name, final String option, final Object value) {
        if (value instanceof String text) {
            return text;
        }
        throw failure(name, option + " takes a VARCHAR");
    }

    private static List<String> texts(final String name, final String option, final Object value) {
        return switch (value) {
            case String one -> List.of(one);
            case List<?> list when list.stream().allMatch(String.class::isInstance) -> list.stream()
                    .map(String.class::cast).toList();
            default -> throw failure(name, option + " takes a VARCHAR or a list of them");
        };
    }

    /**
     * A count of 0 or more: a whole number, or its digits as DuckDB takes {@code max_line_size}.
     */
    private static int count(final String name, final String option, final Object value) {
        final long number = switch (value) {
            case Number whole when !(value instanceof Double) -> whole.longValue();
            case String digits when digits.matches("[0-9]{1,9}") -> Long.parseLong(digits);
            default -> -1;
        };
        if (number < 0 || number > Integer.MAX_VALUE) {
            throw failure(name, option + " takes a count of 0 or more");
        }
        return (int) number;
    }

    private static Malformed failure(final String name, final String why) {
        return new Malformed(new ErrorDetails(Kind.INVALID, name + ": " + why));
    }

    /**
     * The scan of {@code targets} in {@code format}: one file with no path column as itself, else a dataset of the
     * format's files, whose registry holds the table formats so a table is found and refused.
     */
    private static Result<Scan, ErrorDetails> open(final List<Sources.Target> targets, final Read read,
            final Format format, final EngineOptions options) {
        final var target = Sources.followed(targets.getFirst());
        if (targets.size() == 1 && read.filename() == null) {
            final var entry = Malformed.unwrap(target.storage().stat(target.location()));
            if (entry.isPresent() && !entry.get().directory()) {
                return format.open(target.storage(), target.location(), Sources.context(options));
            }
        }
        // read_csv sniffs the first CSV file of its first path, for every file it reads.
        final var reading = format instanceof Sniffing sniffing ? sniffing.listed(Sniffing.first(target.storage(),
                target.location(), Formats.of(List.of(format)), target.root())) : format;
        final var formats = Formats.of(List.of(new DeltaFormat(), new IcebergFormat(), reading));
        return Result.ok(DatasetScan.builder(target.storage(), target.location()).root(target.root())
                .files(targets.stream().map(Sources.Target::location).toList()).hive(read.hive())
                .filename(read.filename()).options(DatasetOptions.builder().formats(formats).build()).build());
    }

    /**
     * The value {@code expression} folds to, or empty when it reads a column, holds a subquery or is NULL.
     */
    static Optional<Object> fold(final Expression expression, final EngineOptions options) {
        // A list literal folds element by element.
        if (expression instanceof Expression.Call call && call.name().equals("[]")) {
            final var values = new ArrayList<Object>();
            for (final var element : call.arguments()) {
                final var value = fold(element, options);
                if (value.isEmpty()) {
                    return Optional.empty();
                }
                values.add(value.get());
            }
            return Optional.of(Collections.unmodifiableList(values));
        }
        // A struct literal folds to its members by name, in order.
        if (expression instanceof Expression.Call call && call.name().equals("{}")) {
            final var members = new LinkedHashMap<String, Object>();
            for (var i = 0; i + 1 < call.arguments().size(); i += 2) {
                final var key = fold(call.arguments().get(i), options);
                final var value = fold(call.arguments().get(i + 1), options);
                if (key.isEmpty() || value.isEmpty()) {
                    return Optional.empty();
                }
                members.put(String.valueOf(key.get()), value.get());
            }
            return Optional.of(Collections.unmodifiableMap(members));
        }
        final var logical = new Converter().convert(expression);
        if (!(logical instanceof Ok(var converted))) {
            return Optional.empty();
        }
        final var physical = new PhysicalPlanBuilder(new Catalog(), options).expression(converted,
                new Schema(List.of()));
        return physical instanceof Ok(PhysicalLiteralExpression literal) ? Optional.ofNullable(literal.value())
                : Optional.empty();
    }

    /**
     * {@code value} as a flag: a BOOLEAN, or a whole number, true when not 0.
     */
    private static Result<Boolean, ErrorDetails> flag(final String name, final String option, final Object value) {
        return switch (value) {
            case Boolean flag -> Result.ok(flag);
            case Long number -> Result.ok(number != 0);
            case Integer number -> Result.ok(number != 0);
            default -> invalid(name, option + " takes a BOOLEAN");
        };
    }

    private static <T> Result<T, ErrorDetails> invalid(final String name, final String why) {
        return Result.fail(Kind.INVALID, name + ": " + why);
    }
}
