package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Version;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Interoperability with DuckDB (the {@code duckdb} command) and pyarrow ({@code python3}): every table of
 * {@link Written} that covers a type (every integer and float width, booleans, strings, binary, dates, timestamps,
 * times, decimals of three precisions, nulls, and LIST, MAP and STRUCT at several depths) is written with every
 * {@link ParquetCompression} and both versions and read by each tool, which must see the types and values written;
 * and the files each tool writes from it, under each of its codecs and data page versions, read here with the
 * values written. DuckDB compares the values itself, against literals cast to the expected types; pyarrow's values
 * are compared as text, floats in Python's {@code float.hex} form so that every bit counts (DuckDB's comparison
 * cannot tell -0.0 from 0.0; pyarrow's can). Each test is skipped when its tool is not installed, as
 * {@code compression.ToolsTests} skips. Two known differences are asserted, not hidden: a map's key is written
 * required whatever its field says, as the format requires; and DuckDB's version 2 writes the deltas of an INT32
 * column spanning more than 2^31 at 33 bits, which this reader (as pyarrow) refuses as CORRUPT. Also files DuckDB
 * writes, pyarrow's and Spark's nested files (Spark through pyspark under a JDK 21 or 17 as delta's interop tests
 * find it), pyarrow reading an INT32 DELTA, and pyarrow's Parquet times, each tagged {@code interop}.
 */
class InteropTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final Map<String, Boolean> AVAILABLE = new ConcurrentHashMap<>();

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSSSSS");

    /**
     * The tool codecs, by this module's: DuckDB's name, then pyarrow's.
     */
    private static final Map<ParquetCompression, List<String>> CODECS = Map.of(
            ParquetCompression.NONE, List.of("uncompressed", "none"),
            ParquetCompression.SNAPPY, List.of("snappy", "snappy"), ParquetCompression.GZIP, List.of("gzip", "gzip"),
            ParquetCompression.ZSTD, List.of("zstd", "zstd"), ParquetCompression.LZ4_RAW, List.of("lz4_raw", "lz4"));

    /**
     * Prints each file's fields and values, one per line, in the form {@link #python(Object, Field)} writes.
     */
    private static final String READ = """
            import sys, json, datetime, decimal
            import pyarrow as pa, pyarrow.parquet as pq
            UTC = datetime.timezone.utc
            def nullable(f):
                return '' if f.nullable else '!'
            def kind(t):
                if pa.types.is_map(t):
                    return 'map<' + nullable(t.key_field) + kind(t.key_type) + ', ' + nullable(t.item_field) \\
                        + kind(t.item_type) + '>'
                if pa.types.is_list(t) or pa.types.is_large_list(t):
                    return 'list<' + nullable(t.value_field) + kind(t.value_type) + '>'
                if pa.types.is_struct(t):
                    return 'struct<' + ', '.join(t.field(i).name + ': ' + nullable(t.field(i)) + kind(t.field(i).type)
                        for i in range(t.num_fields)) + '>'
                return str(t)
            def text(v):
                if v is None:
                    return 'null'
                if isinstance(v, bool):
                    return 'true' if v else 'false'
                if isinstance(v, int):
                    return str(v)
                if isinstance(v, float):
                    return v.hex()
                if isinstance(v, str):
                    return json.dumps(v)
                if isinstance(v, bytes):
                    return 'x' + v.hex()
                if isinstance(v, decimal.Decimal):
                    return format(v, 'f')
                if isinstance(v, datetime.datetime):
                    epoch = datetime.datetime(1970, 1, 1, tzinfo=UTC if v.tzinfo else None)
                    return 'ts' + str((v - epoch) // datetime.timedelta(microseconds=1))
                if isinstance(v, datetime.date):
                    return 'd' + v.isoformat()
                if isinstance(v, datetime.time):
                    return 't' + str(((v.hour * 60 + v.minute) * 60 + v.second) * 1000000 + v.microsecond)
                if isinstance(v, dict):
                    return '{' + ', '.join(json.dumps(k) + ': ' + text(x) for k, x in v.items()) + '}'
                if isinstance(v, tuple):
                    return '(' + text(v[0]) + ', ' + text(v[1]) + ')'
                if isinstance(v, list):
                    return '[' + ', '.join(text(x) for x in v) + ']'
                return 'unknown ' + repr(v)
            for path in sys.argv[1:]:
                table = pq.read_table(path)
                label = path.rsplit('/', 1)[-1]
                for f in table.schema:
                    print(label + '\\t' + f.name + '\\t' + nullable(f) + kind(f.type))
                for name in table.column_names:
                    for i, v in enumerate(table.column(name).to_pylist()):
                        print(label + '\\t' + name + '\\t' + str(i) + '\\t' + text(v))
            """;

    /**
     * Copies the first argument to each later {@code path:codec:version}, with pyarrow's writer.
     */
    private static final String WRITE = """
            import sys
            import pyarrow.parquet as pq
            table = pq.read_table(sys.argv[1])
            for target in sys.argv[2:]:
                path, codec, version = target.split(':')
                pq.write_table(table, path, compression=codec, data_page_version=version, row_group_size=700)
            """;

    /**
     * gen_external.py's {@code pa_nested}: pyarrow writes a list, a struct and a map to argv[1].
     */
    private static final String NESTED = """
            import sys
            import pyarrow as pa, pyarrow.parquet as pq
            table = pa.table({
                "tags": pa.array([[1, 2], [], [9]], type=pa.list_(pa.int64())),
                "info": pa.array([{"a": 1, "b": "x"}, {"a": 2, "b": "y"}, {"a": 3, "b": "z"}],
                                 type=pa.struct([("a", pa.int64()), ("b", pa.string())])),
                "props": pa.array([[("k1", 1)], [("k2", 2)], [("k3", 3)]], type=pa.map_(pa.string(), pa.int64())),
            })
            pq.write_table(table, sys.argv[1])
            """;

    /**
     * gen_external.py's {@code spark_nested}: Spark, under the JDK argv[1], writes INT96 timestamps to argv[2].
     */
    private static final String INT96 = """
            import os, sys, datetime
            os.environ["JAVA_HOME"] = sys.argv[1]
            from pyspark.sql import SparkSession, Row
            spark = (SparkSession.builder.master("local[1]").appName("interop")
                     .config("spark.sql.parquet.outputTimestampType", "INT96")
                     .config("spark.ui.enabled", "false").getOrCreate())
            try:
                rows = [Row(id=1, tags=[1, 2], info=Row(a=1, b="x"), ts=datetime.datetime(2021, 1, 2, 3, 4, 5)),
                        Row(id=2, tags=[3], info=Row(a=2, b="y"), ts=datetime.datetime(2021, 6, 7, 8, 9, 10))]
                spark.createDataFrame(rows).write.mode("overwrite").parquet(sys.argv[2])
            finally:
                spark.stop()
            """;

    /**
     * validate_all.py's {@code v_int32_delta}: the type and values pyarrow reads from column v of argv[1].
     */
    private static final String INT32 = """
            import sys, json
            import pyarrow.parquet as pq
            t = pq.read_table(sys.argv[1])
            print(json.dumps({"type": str(t.schema.field("v").type), "v": t.column("v").to_pylist()}))
            """;

    /**
     * Pyarrow writes a time column of the kind argv[2] and unit argv[3] to argv[1].
     */
    private static final String TIMES = """
            import sys, datetime, pyarrow as pa, pyarrow.parquet as pq
            values = [datetime.time(9, 15), None, datetime.time(23, 59, 59, 999000)]
            pq.write_table(pa.table({"t": pa.array(values, getattr(pa, sys.argv[2])(sys.argv[3]))}), sys.argv[1])
            """;

    /**
     * The tables with an INT32 column whose values span more than 2^31.
     */
    private static final Set<String> OVERWIDE = Set.of("types", "dictionary");

    @TempDir
    private Path directory;

    /**
     * The tables written: every table of {@link Written} that covers a type or a nesting.
     */
    static Stream<String> cases() {
        return Stream.concat(Stream.of("types", "kinds", "scalars", "dictionary", "big", "flat", "pages", "plain",
                "booleans"), Written.nested().stream().map(file -> file.name().replace(".parquet", "")));
    }

    private static Table table(final String name) {
        return switch (name) {
            case "types" -> Written.types();
            case "kinds" -> Written.kinds();
            case "scalars" -> Written.scalars();
            case "dictionary" -> Written.dictionary();
            case "big" -> Written.big();
            case "flat" -> Written.flat();
            case "pages" -> Written.pages();
            case "plain" -> Written.plain();
            case "booleans" -> Written.booleans();
            default -> Written.nested().stream().filter(file -> file.name().equals(name + ".parquet")).findFirst()
                    .orElseThrow().table();
        };
    }

    /**
     * Skips the test unless {@code command} runs and exits 0.
     */
    private static void available(final String... command) {
        final var key = String.join(" ", command);
        assumeTrue(AVAILABLE.computeIfAbsent(key, ignored -> probe(command)), key + " not available");
    }

    private static boolean probe(final String... command) {
        try {
            final var process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(Redirect.DISCARD)
                    .start();
            return process.waitFor() == 0;
        } catch (final IOException error) {
            return false;
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static void duckdb() {
        available("duckdb", "--version");
    }

    private static void pyarrow() {
        available("python3", "-I", "-c", "import pyarrow.parquet");
    }

    /**
     * The home of a JDK Spark 4.1 runs on, 21 or 17 (its Hadoop fails on the Java 25 the tests run on), as delta's
     * interop tests find it; skips the test when there is none or no pyspark.
     */
    static String spark() {
        available("python3", "-I", "-c", "import pyspark");
        final var home = Stream.of("21", "17").map(InteropTests::home).filter(Objects::nonNull).findFirst();
        assumeTrue(home.isPresent(), "no Java 21 or 17 for Spark");
        return home.get();
    }

    /**
     * The home of the JDK of {@code version} macOS's {@code java_home} finds, or null.
     */
    private static String home(final String version) {
        if (!probe("/usr/libexec/java_home", "-F", "-v", version)) {
            return null;
        }
        return run("", List.of("/usr/libexec/java_home", "-F", "-v", version)).output().strip();
    }

    private static byte[] drain(final InputStream stream) {
        try (stream) {
            return stream.readAllBytes();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Runs {@code command} with {@code input} on its standard input.
     */
    private static Run run(final String input, final List<String> command) {
        try {
            final var process = new ProcessBuilder(command).start();
            final var output = CompletableFuture.supplyAsync(() -> drain(process.getInputStream()));
            final var errors = CompletableFuture.supplyAsync(() -> drain(process.getErrorStream()));
            try (var stdin = process.getOutputStream()) {
                stdin.write(input.getBytes(StandardCharsets.UTF_8));
            }
            final var code = process.waitFor();
            return new Run(code, new String(output.join(), StandardCharsets.UTF_8),
                    new String(errors.join(), StandardCharsets.UTF_8));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    /**
     * The lines {@code command} prints, after asserting that it succeeded.
     */
    private static List<String> lines(final String input, final List<String> command) {
        final var run = run(input, command);
        assertEquals(0, run.code(), () -> String.join(" ", command) + ": " + run.errors());
        return run.output().lines().toList();
    }

    static List<String> python(final String script, final List<String> arguments) {
        final var command = new ArrayList<>(List.of("python3", "-I", "-c", script));
        command.addAll(arguments);
        return lines("", command);
    }

    private static List<String> duckdb(final String sql) {
        return lines(sql, List.of("duckdb", "-list", "-separator", "\t", "-noheader"));
    }

    private static Result<Table, ErrorDetails> read(final String path) {
        return new ParquetReader(ParquetOptions.defaults()).read(LOCAL, Location.file(path), ScanOptions.defaults());
    }

    /**
     * The file's schema, from its footer, by which the values are typed.
     */
    private static List<Field> schema(final String path) {
        return ok(new ParquetReader(ParquetOptions.defaults()).schema(LOCAL, Location.file(path),
                ScanOptions.defaults())).fields();
    }

    /**
     * The fields and values of {@code table}, as READ prints them for the file {@code label}.
     */
    private static List<String> python(final String label, final Table table) {
        return python(label, table.schema().fields(), table);
    }

    /**
     * The values of {@code table} as {@code fields} type them, and the fields, as READ prints them.
     */
    private static List<String> python(final String label, final List<Field> fields, final Table table) {
        final var out = new ArrayList<String>();
        for (final var field : fields) {
            out.add(label + "\t" + field.name() + "\t" + kind(field));
        }
        for (final var field : fields) {
            final var values = table.column(field.name()).value().orElseThrow().values();
            for (var i = 0; i < values.size(); i++) {
                out.add(label + "\t" + field.name() + "\t" + i + "\t" + python(values.get(i), field));
            }
        }
        return out;
    }

    /**
     * The values alone of {@link #python(String, List, Table)}.
     */
    private static List<String> values(final List<String> lines) {
        return lines.stream().filter(line -> line.split("\t").length == 4).toList();
    }

    /**
     * The fields alone of {@link #python(String, List, Table)}, with nullability left out: DuckDB writes every
     * column optional.
     */
    private static List<String> fields(final List<String> lines) {
        return lines.stream().filter(line -> line.split("\t").length == 3).map(line -> line.replace("!", ""))
                .toList();
    }

    // pyarrow's form: the text READ prints.

    /**
     * {@code field}'s type in pyarrow's terms, {@code !} before a required one.
     */
    private static String kind(final Field field) {
        final var mark = field.nullable() ? "" : "!";
        return mark + switch (field.type()) {
            case BOOLEAN -> "bool";
            case INT8 -> "int8";
            case INT16 -> "int16";
            case INT32 -> "int32";
            case INT64 -> "int64";
            case FLOAT32 -> "float";
            case FLOAT64 -> "double";
            case STRING -> "string";
            case BINARY -> "binary";
            case DATE -> "date32[day]";
            case TIMESTAMP -> "timestamp[us, tz=UTC]";
            case TIME -> "time64[us]";
            // Written as 16 bytes.
            case INTERVAL -> "fixed_size_binary[16]";
            case UUID -> "extension<arrow.uuid>";
            case DECIMAL -> "decimal128(" + field.precision() + ", " + field.scale() + ")";
            case LIST -> "list<" + kind(field.children().getFirst()) + ">";
            case MAP -> {
                // The writer makes a map's key required, as the format requires, whatever the field says.
                final var entry = field.children().getFirst().children();
                yield "map<" + kind(entry.getFirst().withNullable(false)) + ", " + kind(entry.get(1)) + ">";
            }
            case STRUCT -> field.children().stream().map(child -> child.name() + ": " + kind(child))
                    .collect(Collectors.joining(", ", "struct<", ">"));
            case NULL -> "null";
        };
    }

    /**
     * {@code value} of {@code field} in READ's form.
     */
    private static String python(final Object value, final Field field) {
        if (value == null) {
            return "null";
        }
        return switch (field.type()) {
            case BOOLEAN, INT8, INT16, INT32, INT64 -> value.toString();
            case FLOAT32 -> hex(((Number) value).floatValue());
            case FLOAT64 -> hex(((Number) value).doubleValue());
            case STRING -> json((String) value);
            case BINARY -> "x" + HexFormat.of().formatHex((byte[]) value);
            case DATE -> "d" + LocalDate.ofInstant((Instant) value, ZoneOffset.UTC);
            case TIMESTAMP -> "ts" + micros((Instant) value);
            case TIME -> "t" + ((Duration) value).toNanos() / 1000;
            case INTERVAL, UUID -> value.toString();
            case DECIMAL -> new BigDecimal((BigInteger) value, field.scale()).toPlainString();
            case LIST -> ((List<?>) value).stream().map(item -> python(item, field.children().getFirst()))
                    .collect(Collectors.joining(", ", "[", "]"));
            case MAP -> {
                final var entry = field.children().getFirst().children();
                yield ((Map<?, ?>) value).entrySet().stream().map(pair -> "(" + python(pair.getKey(),
                        entry.getFirst()) + ", " + python(pair.getValue(), entry.get(1)) + ")")
                        .collect(Collectors.joining(", ", "[", "]"));
            }
            case STRUCT -> field.children().stream().map(child -> json(child.name()) + ": "
                    + python(((Map<?, ?>) value).get(child.name()), child))
                    .collect(Collectors.joining(", ", "{", "}"));
            case NULL -> "null";
        };
    }

    private static long micros(final Instant instant) {
        return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), 1_000_000L), instant.getNano() / 1000);
    }

    /**
     * Python's {@code float.hex}: every bit of {@code value}.
     */
    private static String hex(final double value) {
        if (Double.isNaN(value)) {
            return "nan";
        }
        if (Double.isInfinite(value)) {
            return value > 0 ? "inf" : "-inf";
        }
        final var bits = Double.doubleToRawLongBits(value);
        final var sign = bits < 0 ? "-" : "";
        final var exponent = (int) (bits >>> 52 & 0x7ff);
        final var mantissa = bits & (1L << 52) - 1;
        if (exponent == 0 && mantissa == 0) {
            return sign + "0x0.0p+0";
        }
        if (exponent == 0) {
            return sign + String.format("0x0.%013xp-1022", mantissa);
        }
        return sign + String.format("0x1.%013xp%+d", mantissa, exponent - 1023);
    }

    /**
     * Python's {@code json.dumps} of {@code text}: ASCII only.
     */
    private static String json(final String text) {
        final var out = new StringBuilder("\"");
        for (final var c : text.toCharArray()) {
            if (c == '"' || c == '\\') {
                out.append('\\').append(c);
            } else if (c < 0x20 || c > 0x7e) {
                out.append(String.format("\\u%04x", (int) c));
            } else {
                out.append(c);
            }
        }
        return out.append('"').toString();
    }

    /**
     * {@code field}'s type in DuckDB's terms.
     */
    private static String duck(final Field field) {
        return switch (field.type()) {
            case BOOLEAN -> "BOOLEAN";
            case INT8 -> "TINYINT";
            case INT16 -> "SMALLINT";
            case INT32 -> "INTEGER";
            case INT64 -> "BIGINT";
            case FLOAT32 -> "FLOAT";
            case FLOAT64 -> "DOUBLE";
            case STRING -> "VARCHAR";
            case BINARY -> "BLOB";
            case DATE -> "DATE";
            case TIMESTAMP -> "TIMESTAMP WITH TIME ZONE";
            case TIME -> "TIME";
            case INTERVAL -> "INTERVAL";
            case UUID -> "UUID";
            case DECIMAL -> "DECIMAL(" + field.precision() + "," + field.scale() + ")";
            case LIST -> duck(field.children().getFirst()) + "[]";
            case MAP -> {
                final var entry = field.children().getFirst().children();
                yield "MAP(" + duck(entry.getFirst()) + ", " + duck(entry.get(1)) + ")";
            }
            case STRUCT -> field.children().stream().map(child -> child.name() + " " + duck(child))
                    .collect(Collectors.joining(", ", "STRUCT(", ")"));
            case NULL -> "NULL";
        };
    }

    /**
     * {@code value} of {@code field} as a DuckDB literal, which the cast to the column's type completes.
     */
    private static String literal(final Object value, final Field field) {
        if (value == null) {
            return "NULL";
        }
        return switch (field.type()) {
            case BOOLEAN -> value.toString();
            case INT8, INT16, INT32, INT64 -> "'" + value + "'";
            case FLOAT32 -> "'" + ((Number) value).floatValue() + "'";
            case FLOAT64 -> "'" + ((Number) value).doubleValue() + "'";
            case STRING -> "'" + ((String) value).replace("'", "''") + "'";
            case BINARY -> {
                final var out = new StringBuilder("'");
                for (final var b : (byte[]) value) {
                    out.append(String.format("\\x%02X", b & 0xff));
                }
                yield out.append("'::BLOB").toString();
            }
            case DATE -> "'" + LocalDate.ofInstant((Instant) value, ZoneOffset.UTC) + "'";
            case TIMESTAMP -> "'" + value + "'";
            case TIME -> "'" + LocalTime.ofNanoOfDay(((Duration) value).toNanos()).format(TIME) + "'";
            case INTERVAL -> "INTERVAL '" + value + "'";
            case UUID -> "UUID '" + value + "'";
            case DECIMAL -> "'" + new BigDecimal((BigInteger) value, field.scale()).toPlainString() + "'";
            case LIST -> ((List<?>) value).stream().map(item -> literal(item, field.children().getFirst()))
                    .collect(Collectors.joining(", ", "[", "]"));
            case MAP -> {
                final var entry = field.children().getFirst().children();
                yield ((Map<?, ?>) value).entrySet().stream().map(pair -> literal(pair.getKey(), entry.getFirst())
                        + ": " + literal(pair.getValue(), entry.get(1))).collect(Collectors.joining(", ", "MAP {",
                                "}"));
            }
            case STRUCT -> field.children().stream().map(child -> "'" + child.name() + "': "
                    + literal(((Map<?, ?>) value).get(child.name()), child))
                    .collect(Collectors.joining(", ", "{", "}"));
            case NULL -> "NULL";
        };
    }

    /**
     * The statement that creates DuckDB's table {@code e}: {@code table}, with each row's number.
     */
    private static String expected(final Table table) {
        final var fields = table.schema().fields();
        final var rows = new ArrayList<String>();
        for (var i = 0; i < table.size(); i++) {
            final var row = new ArrayList<String>(List.of(Integer.toString(i)));
            for (final var field : fields) {
                final var value = table.column(field.name()).value().orElseThrow().values().get(i);
                row.add("CAST(" + literal(value, field) + " AS " + duck(field) + ")");
            }
            rows.add(row.stream().collect(Collectors.joining(", ", "(", ")")));
        }
        final var names = fields.stream().map(field -> "\"" + field.name() + "\"")
                .collect(Collectors.joining(", "));
        return "CREATE TEMP TABLE e AS SELECT * FROM (VALUES " + String.join(",\n", rows) + ") v(r, " + names
                + ");\n";
    }

    /**
     * The statements that print the fields and the row count DuckDB reads from {@code path}, and every value that
     * differs from table {@code e}'s, as {@code label, column, row, read, expected}.
     */
    private static String compare(final String label, final String path, final Table table) {
        final var file = "read_parquet('" + path + "')";
        final var out = new StringBuilder();
        out.append("SELECT '").append(label).append("', column_name, column_type FROM (DESCRIBE SELECT * FROM ")
                .append(file).append(");\n");
        out.append("SELECT '").append(label).append("', 'rows', count(*) FROM ").append(file).append(";\n");
        final var checks = new ArrayList<String>();
        for (final var field : table.schema().fields()) {
            final var name = "\"" + field.name() + "\"";
            checks.add("SELECT '" + label + "', '" + field.name() + "', r, CAST(a." + name + " AS VARCHAR), CAST(e."
                    + name + " AS VARCHAR) FROM (SELECT *, file_row_number AS r FROM read_parquet('" + path
                    + "', file_row_number = true)) a FULL JOIN e USING (r) WHERE a." + name
                    + " IS DISTINCT FROM e." + name);
        }
        out.append(String.join("\nUNION ALL\n", checks)).append(";\n");
        return out.toString();
    }

    // DuckDB's form: its type names, and literals cast to them.

    /**
     * What {@link #compare} prints when DuckDB reads {@code table} as it was written.
     */
    private static List<String> compared(final String label, final Table table) {
        final var out = new ArrayList<String>();
        for (final var field : table.schema().fields()) {
            out.add(label + "\t" + field.name() + "\t" + duck(field));
        }
        out.add(label + "\trows\t" + table.size());
        return out;
    }

    private String path(final String name) {
        return directory.resolve(name).toString();
    }

    /**
     * Writes {@code table} under every codec and both versions, in row groups of 700 rows.
     */
    private List<Variant> write(final String name, final Table table) {
        final var variants = new ArrayList<Variant>();
        for (final var codec : ParquetCompression.values()) {
            for (final var version : List.of(1, 2)) {
                final var options = ParquetOptions.builder().compression(codec).version(version).rows(700).build();
                final var variant = new Variant(name + "-" + codec.name().toLowerCase() + "-v" + version + ".parquet",
                        options);
                ok(new ParquetWriter(options).write(LOCAL, Location.file(path(variant.name())), table));
                variants.add(variant);
            }
        }
        return variants;
    }

    @ParameterizedTest
    @MethodSource("cases")
    void testDuckDBReadsWhatTheWriterWrites(final String name) {
        duckdb();
        final var table = table(name);
        final var sql = new StringBuilder("SET TimeZone = 'UTC';\n").append(expected(table));
        final var expected = new ArrayList<String>();
        for (final var variant : write(name, table)) {
            sql.append(compare(variant.name(), path(variant.name()), table));
            expected.addAll(compared(variant.name(), table));
        }
        assertEquals(expected, duckdb(sql.toString()));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void testPyarrowReadsWhatTheWriterWrites(final String name) {
        pyarrow();
        final var table = table(name);
        final var variants = write(name, table);
        final var expected = new ArrayList<String>();
        for (final var variant : variants) {
            expected.addAll(python(variant.name(), table));
        }
        assertEquals(expected, python(READ, variants.stream().map(variant -> path(variant.name())).toList()));
    }

    /**
     * DuckDB's codecs and page versions, each a {@code COPY} of the file written here.
     */
    @ParameterizedTest
    @MethodSource("cases")
    void testTheReaderReadsWhatDuckDBWrites(final String name) {
        duckdb();
        final var table = table(name);
        final var source = path(write(name, table).getFirst().name());
        final var sql = new StringBuilder();
        final var targets = new LinkedHashMap<String, String>();
        for (final var codec : ParquetCompression.values()) {
            for (final var version : List.of("V1", "V2")) {
                final var label = name + "-duckdb-" + CODECS.get(codec).getFirst() + "-" + version + ".parquet";
                targets.put(label, path(label));
                sql.append("COPY (SELECT * EXCLUDE (file_row_number) FROM read_parquet('").append(source)
                        .append("', file_row_number = true) ORDER BY file_row_number) TO '").append(path(label))
                        .append("' (FORMAT parquet, COMPRESSION ").append(CODECS.get(codec).getFirst())
                        .append(", PARQUET_VERSION ").append(version).append(", ROW_GROUP_SIZE 700);\n");
            }
        }
        duckdb(sql.toString());
        for (final var target : targets.entrySet()) {
            final var read = read(target.getValue());
            if (OVERWIDE.contains(name) && target.getKey().endsWith("-V2.parquet")) {
                // DuckDB's version 2 writes the deltas of an INT32 column whose values span more than 2^31 at 33
                // bits, which the format does not allow; this reader and pyarrow refuse the file.
                failsWith(read, Kind.CORRUPT, "DELTA_BINARY_PACKED: bit width 33 exceeds the 32-bit type");
                continue;
            }
            final var expected = python(target.getKey(), table);
            final var actual = python(target.getKey(), schema(target.getValue()), ok(read));
            assertEquals(values(expected), values(actual), target.getKey());
            assertEquals(fields(expected), fields(actual), target.getKey());
        }
    }

    /**
     * pyarrow's codecs and both data page versions, each a copy of the file written here.
     */
    @ParameterizedTest
    @MethodSource("cases")
    void testTheReaderReadsWhatPyarrowWrites(final String name) {
        pyarrow();
        final var table = table(name);
        final var source = path(write(name, table).getFirst().name());
        final var arguments = new ArrayList<>(List.of(source));
        final var targets = new LinkedHashMap<String, String>();
        for (final var codec : ParquetCompression.values()) {
            for (final var version : List.of("1.0", "2.0")) {
                final var label = name + "-pyarrow-" + CODECS.get(codec).get(1) + "-" + version + ".parquet";
                targets.put(label, path(label));
                arguments.add(path(label) + ":" + CODECS.get(codec).get(1) + ":" + version);
            }
        }
        python(WRITE, arguments);
        for (final var target : targets.entrySet()) {
            assertEquals(python(target.getKey(), table), python(target.getKey(), schema(target.getValue()),
                    ok(read(target.getValue()))), target.getKey());
        }
    }

    /**
     * Pyarrow reads RLE in every chunk's encodings, a FIXED_LEN_BYTE_ARRAY decimal's min and max, and
     * {@code created_by} naming this library's version.
     */
    @Test
    @Tag("interop")
    @Timeout(300)
    void testPyarrowReadsTheEncodingsStatisticsAndCreatedBy() {
        pyarrow();
        final var path = path("t.parquet");
        final var schema = new Schema(List.of(Field.of("r", DataType.INT64, false), Field.of("o", DataType.INT64),
                Field.decimal("d", 30, 2)));
        final var rows = new ArrayList<Map<String, Object>>();
        rows.add(Map.of("r", 1L, "o", 1L, "d", BigInteger.valueOf(325)));
        final var second = new HashMap<String, Object>();
        second.put("r", 2L);
        second.put("o", null);
        second.put("d", BigInteger.valueOf(-500));
        rows.add(second);
        rows.add(Map.of("r", 3L, "o", 3L, "d", BigInteger.valueOf(10000)));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path), ok(Table.rows("t", rows,
                schema))));
        final var lines = python("""
                import json, sys, pyarrow.parquet as pq
                m = pq.ParquetFile(sys.argv[1]).metadata
                group = m.row_group(0)
                d = group.column(2).statistics
                print(json.dumps({
                  "encodings": [list(group.column(i).encodings) for i in range(3)],
                  "min": str(d.min), "max": str(d.max), "physical": group.column(2).physical_type,
                  "created_by": m.created_by,
                }))
                """, List.of(path));
        final var read = (Map<?, ?>) ok(JSON.parse(lines.getLast()));
        for (final var encodings : (List<?>) read.get("encodings")) {
            assertTrue(((List<?>) encodings).contains("RLE"), String.valueOf(encodings));
        }
        assertEquals("FIXED_LEN_BYTE_ARRAY", read.get("physical"));
        assertEquals("-5.00", read.get("min"));
        assertEquals("100.00", read.get("max"));
        assertEquals("libbigdata version " + Version.VALUE, read.get("created_by"));
    }

    @Test
    @Tag("interop")
    @Timeout(300)
    void testPyarrowReadsTheSortOrderAndAZSTDLevelFile() {
        pyarrow();
        final var path = path("sorted.parquet");
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 3000; i++) {
            rows.add(Map.of("id", (long) i, "name", "n" + (2999 - i)));
        }
        final var options = ParquetOptions.builder().rows(1000).compression(ParquetCompression.ZSTD).level(19)
                .sorting(List.of(new ParquetSort("name", true, false), new ParquetSort("id", false, true))).build();
        ok(new ParquetWriter(options).write(LOCAL, Location.file(path), ok(Table.rows("t", rows))));
        final var lines = python("""
                import json, sys, pyarrow.parquet as pq
                f = pq.ParquetFile(sys.argv[1])
                m = f.metadata
                print(json.dumps({
                  "sorting": [[[c.column_index, c.descending, c.nulls_first] for c in m.row_group(g).sorting_columns]
                              for g in range(m.num_row_groups)],
                  "codec": m.row_group(0).column(0).compression,
                  "rows": f.read().num_rows,
                }))
                """, List.of(path));
        final var read = (Map<?, ?>) ok(JSON.parse(lines.getLast()));
        final var names = ok(Table.rows("t", rows)).schema().fields().stream().map(Field::name).toList();
        final var order = List.of(List.of((long) names.indexOf("name"), true, false),
                List.of((long) names.indexOf("id"), false, true));
        assertEquals(List.of(order, order, order), read.get("sorting"));
        assertEquals("ZSTD", read.get("codec"));
        assertEquals(3000L, read.get("rows"));
    }

    /**
     * Pyarrow reads a column of only NULLs as null: the column is written as INT32
     * under the UNKNOWN logical type, which pyarrow reads as its null type.
     */
    @Test
    @Tag("interop")
    @Timeout(300)
    void testPyarrowReadsAColumnOfOnlyNULLsAsNull() {
        pyarrow();
        final var path = path("n.parquet");
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var id : List.of(1L, 2L)) {
            final var row = new HashMap<String, Object>();
            row.put("id", id);
            row.put("n", null);
            rows.add(row);
        }
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("n", DataType.NULL)));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path), ok(Table.rows("t", rows,
                schema))));
        final var lines = python("""
                import json, sys, pyarrow.parquet as pq
                t = pq.read_table(sys.argv[1])
                print(json.dumps([str(t.schema.field("n").type), t.column("n").to_pylist()]))
                """, List.of(path));
        assertEquals(Arrays.asList("null", Arrays.asList(null, null)), ok(JSON.parse(lines.getLast())));
    }

    /**
     * INT96 nanoseconds of day are checked, through a file: pyarrow writes 1970-01-01 as
     * one plain, uncompressed INT96 value, whose nanoseconds of day are then patched out of a day's range.
     */
    @Test
    @Tag("interop")
    @Timeout(300)
    void testINT96NanosecondsOfDayAreChecked() throws IOException {
        pyarrow();
        final var path = Path.of(path("int96.parquet"));
        python("""
                import sys, datetime, pyarrow as pa, pyarrow.parquet as pq
                t = pa.table({"ts": pa.array([datetime.datetime(1970, 1, 1)], pa.timestamp("us"))})
                pq.write_table(t, sys.argv[1], compression="NONE", use_dictionary=False,
                               use_deprecated_int96_timestamps=True, write_statistics=False)
                """, List.of(path.toString()));
        final var location = Location.file(path.toString());
        final var reader = new ParquetReader(ParquetOptions.defaults());
        assertEquals(List.of(Instant.EPOCH), ok(reader.read(LOCAL, location, ScanOptions.defaults())).column("ts")
                .value().orElseThrow().values());
        final var bytes = Files.readAllBytes(path);
        // Nanoseconds 0, then the Julian day of 1970-01-01 (2440588), little-endian.
        final var value = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN).putLong(0).putInt(2440588).array();
        var at = -1;
        for (var i = 0; i + 12 <= bytes.length && at < 0; i++) {
            if (Arrays.equals(bytes, i, i + 12, value, 0, 12)) {
                at = i;
            }
        }
        assertTrue(at >= 0, "the INT96 value is in the file");
        for (final var nanos : List.of(-1L, 86_400L * 1_000_000_000L)) {
            ByteBuffer.wrap(bytes, at, 8).order(ByteOrder.LITTLE_ENDIAN).putLong(nanos);
            Files.write(path, bytes);
            failsWith(reader.read(LOCAL, location, ScanOptions.defaults()), Kind.CORRUPT,
                    "INT96 nanoseconds of day " + nanos + " is out of range");
        }
    }

    /**
     * A nested file pyarrow writes, which names a list's element {@code item}.
     */
    @Test
    @Tag("interop")
    @Timeout(300)
    void testLibbigdataReadsPyarrowNestedParquetElementNamedItem() {
        pyarrow();
        final var path = path("pa_nested.parquet");
        python(NESTED, List.of(path));
        final var rows = ok(read(path)).rows();
        assertEquals(List.of(List.of(1L, 2L), List.of(), List.of(9L)), rows.stream().map(row -> row.get("tags"))
                .toList());
        assertEquals(Map.of("a", 1L, "b", "x"), rows.getFirst().get("info"));
        assertEquals(Map.of("k1", 1L), rows.getFirst().get("props"));
    }

    /**
     * A nested file Spark writes: a list, a struct and INT96 timestamps.
     */
    @Test
    @Tag("interop")
    @Timeout(300)
    void testLibbigdataReadsSparkNestedINT96Parquet() throws IOException {
        final var home = spark();
        final var root = directory.resolve("spark_nested");
        python(INT96, List.of(home, root.toString()));
        final String file;
        try (var paths = Files.walk(root)) {
            file = paths.map(Path::toString).filter(name -> name.endsWith(".parquet")).sorted().findFirst()
                    .orElseThrow();
        }
        final var rows = new LinkedHashMap<Object, Map<String, Object>>();
        ok(read(file)).rows().forEach(row -> rows.put(row.get("id"), row));
        assertEquals(List.of(1L, 2L), rows.get(1L).get("tags"));
        assertEquals(Map.of("a", 1L, "b", "x"), rows.get(1L).get("info"));
        assertInstanceOf(Instant.class, rows.get(1L).get("ts"));
    }

    /**
     * Pyarrow reads INT32 deltas through a uint32 VLQ, where this reader and writer both
     * use 64-bit arithmetic and so agree with each other whatever the bytes.
     */
    @Test
    @Tag("interop")
    @Timeout(300)
    void testPyarrowReadsInt32DELTAWithADeltaOver2To31() {
        pyarrow();
        final var values = List.of(-2000000000L, 2000000000L, -1999999999L, 1999999998L, -1999999997L, 1999999996L,
                -2147483648L, 2147483647L);
        final var path = path("int32delta.parquet");
        final var schema = new Schema(List.of(Field.of("v", DataType.INT32, false)));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path), ok(Table.rows("t",
                values.stream().map(value -> Map.of("v", value)).toList(), schema))));
        assertEquals(Map.of("type", "int32", "v", values), ok(JSON.parse(python(INT32, List.of(path))
                .getFirst())));
    }

    /**
     * A pyarrow time in each unit reads as TIME.
     */
    @ParameterizedTest
    @ValueSource(strings = {"ms", "us", "ns"})
    @Tag("interop")
    @Timeout(300)
    void testLibbigdataReadsPyarrowParquetTimeUnit(final String unit) {
        pyarrow();
        final var path = path("theirs_" + unit + ".parquet");
        python(TIMES, List.of(path, unit.equals("ms") ? "time32" : "time64", unit));
        final var table = ok(read(path));
        assertEquals(DataType.TIME, table.schema().fields().getFirst().type());
        final var values = new ArrayList<Object>(List.of(Duration.ofHours(9).plusMinutes(15)));
        values.add(null);
        values.add(Duration.ofHours(23).plusMinutes(59).plusSeconds(59).plusMillis(999));
        assertEquals(values, table.column("t").value().orElseThrow().values());
    }

    /**
     * A STRING_SPLIT list, whose field the engine gives its element child, written here and read by DuckDB.
     */
    @Test
    @Tag("interop")
    @Timeout(300)
    void testDuckDBReadsAStringSplitListTheEngineWrites() {
        duckdb();
        final var path = path("split.parquet");
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            final var table = ok(engine.execute("SELECT STRING_SPLIT('a,b', ',') s"));
            ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path), table));
        }
        assertEquals(List.of("VARCHAR[]\t[a, b]"), duckdb("SELECT typeof(s), s FROM read_parquet('" + path
                + "');\n"));
    }

    /**
     * A tool's exit code, standard output and standard error.
     */
    private record Run(int code, String output, String errors) {
    }

    /**
     * A file written here: its name and the options it was written with.
     */
    private record Variant(String name, ParquetOptions options) {
    }

    /**
     * This reader reads Parquet the {@code duckdb} command writes, checked against DuckDB.
     */
    @Nested
    @Tag("interop")
    @Timeout(300)
    class LibbigdataReadsDuckDBWrittenParquet {

        /**
         * Scattered NULLs and a wide dictionary over enough rows for DuckDB's pages of about 122,880 values, so the
         * definition levels are bit-packed with a padded final block.
         */
        @Test
        void testANullableWideDictionaryDOUBLEColumnBitPackedDefLevels() {
            duckdb();
            final var path = path("ddb.parquet");
            duckdb("COPY (SELECT i AS id, CASE WHEN hash(i) % 8 = 0 THEN NULL ELSE (hash(i) % 10000) / 7.0 END AS "
                    + "score FROM range(300000) t(i)) TO '" + path + "' (FORMAT parquet, COMPRESSION snappy);\n");
            final var truth = duckdb("SELECT round(SUM(score), 4), COUNT(score) FROM read_parquet('" + path
                    + "');\n").getFirst().split("\t");
            final var table = ok(read(path));
            assertEquals(300000, table.size());
            var sum = 0.0;
            var present = 0;
            for (final var value : table.column("score").value().orElseThrow().values()) {
                if (value instanceof Number number) {
                    sum += number.doubleValue();
                    present++;
                }
            }
            assertEquals(Long.parseLong(truth[1]), present);
            // The two engines sum about 262,000 doubles in different orders.
            assertEquals(Double.parseDouble(truth[0]), sum, 1.0);
        }

        /**
         * 1000 distinct bigints, so DuckDB's zstd writes long FSE-compressed Huffman weight tables.
         */
        @Test
        void testZstdPagesWithFSECompressedHuffmanWeights() {
            duckdb();
            final var path = path("zstd.parquet");
            duckdb("COPY (SELECT (hash(i) % 1000)::BIGINT AS q FROM range(1000000) t(i)) TO '" + path
                    + "' (FORMAT parquet, COMPRESSION zstd);\n");
            final var truth = duckdb("SELECT SUM(q), COUNT(DISTINCT q) FROM read_parquet('" + path + "');\n")
                    .getFirst().split("\t");
            final var table = ok(read(path));
            assertEquals(1000000, table.size());
            final var values = table.column("q").value().orElseThrow().values();
            assertEquals(Long.parseLong(truth[0]), values.stream().mapToLong(value -> (Long) value).sum());
            assertEquals(Integer.parseInt(truth[1]), Set.copyOf(values).size());
        }
    }
}
