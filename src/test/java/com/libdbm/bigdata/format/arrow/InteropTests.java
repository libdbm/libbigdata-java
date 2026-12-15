package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Interoperability with pyarrow ({@code python3 -I}), as parquet's {@code InteropTests}: Arrow IPC files and streams
 * each way, compressed or not, dates, times and timestamps of every unit, and nanosecond timestamps truncated to
 * microseconds; a table of every core type, nested included, written here in both formats under each codec and read
 * by pyarrow, which must see the types and values written; and a table of every Arrow type the reader maps to a core
 * type, written by pyarrow in both formats under each codec and read here, the widened ones included. Values are
 * compared as text, floats by their bits, times and timestamps as microseconds. The tests go through
 * {@link ArrowWriter} and {@link ArrowReader}. Each test is skipped when {@code python3} with pyarrow is not found,
 * and has a timeout, since it waits for a process.
 */
@Timeout(120)
class InteropTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final ArrowReader READER = new ArrowReader(ArrowOptions.defaults());

    private static final Map<String, Boolean> AVAILABLE = new ConcurrentHashMap<>();

    /**
     * Python's {@code text(scalar)}, the form {@link #text(Object, Field)} writes: floats by their bits, dates and
     * timestamps as microseconds since the epoch truncated toward zero, times as microseconds, a uint64 as a decimal,
     * maps and structs in braces; and {@code lines(table)}, a line of each column's name, type and values.
     */
    private static final String TEXT = """
            import sys, json, struct
            from decimal import Decimal
            import pyarrow as pa, pyarrow.ipc as ipc
            SCALE = {'s': 1000000, 'ms': 1000, 'us': 1, 'ns': -1000}
            def micros(v, unit):
                scale = SCALE[unit]
                if scale > 0:
                    return v * scale
                q = abs(v) // -scale
                return -q if v < 0 else q
            def text(s):
                t = s.type
                if not s.is_valid:
                    return 'null'
                if pa.types.is_boolean(t):
                    return 'true' if s.as_py() else 'false'
                if pa.types.is_uint64(t):
                    return 'n' + str(s.as_py())
                if pa.types.is_integer(t):
                    return str(s.as_py())
                if pa.types.is_floating(t):
                    return 'd' + struct.pack('>d', float(s.as_py())).hex()
                if pa.types.is_string(t) or pa.types.is_large_string(t):
                    return json.dumps(s.as_py(), ensure_ascii=False)
                if pa.types.is_binary(t) or pa.types.is_large_binary(t) or pa.types.is_fixed_size_binary(t):
                    return 'x' + s.as_py().hex()
                if pa.types.is_decimal(t):
                    return 'n' + format(s.as_py(), 'f')
                if pa.types.is_date32(t):
                    return 't' + str(s.value * 86400000000)
                if pa.types.is_date64(t):
                    return 't' + str(s.value * 1000)
                if pa.types.is_timestamp(t):
                    return 't' + str(micros(s.value, t.unit))
                if pa.types.is_time(t):
                    return 'u' + str(micros(s.value, t.unit))
                if pa.types.is_map(t):
                    return '{' + ','.join(text(e[0]) + ':' + text(e[1]) for e in s.values) + '}'
                if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
                    return '[' + ','.join(text(x) for x in s.values) + ']'
                if pa.types.is_struct(t):
                    return '{' + ','.join(json.dumps(t.field(i).name) + ':' + text(s[i])
                                          for i in range(t.num_fields)) + '}'
                return '?' + str(t)
            def lines(table):
                for i, field in enumerate(table.schema):
                    print(field.name + '\\t' + str(field.type) + '\\t['
                          + ','.join(text(v) for v in table.column(i)) + ']')
            """;

    /**
     * Prints the lines of the file or stream argv[1] (argv[2] {@code file} or {@code stream}).
     */
    private static final String READ = TEXT + """
            source = ipc.open_file(sys.argv[1]) if sys.argv[2] == 'file' else ipc.open_stream(sys.argv[1])
            lines(source.read_all())
            """;

    /**
     * Writes a table of every Arrow type the reader maps to argv[1] in the format argv[2] under the codec argv[3], in
     * batches of two rows, and prints its lines.
     */
    private static final String WIDE = TEXT + """
            table = pa.table({
                'i8': pa.array([-128, None, 127], pa.int8()),
                'u8': pa.array([0, None, 255], pa.uint8()),
                'i16': pa.array([-32768, None, 32767], pa.int16()),
                'u16': pa.array([0, None, 65535], pa.uint16()),
                'i32': pa.array([-2**31, None, 2**31 - 1], pa.int32()),
                'u32': pa.array([0, None, 2**32 - 1], pa.uint32()),
                'i64': pa.array([-2**63, None, 2**63 - 1], pa.int64()),
                'u64': pa.array([0, None, 2**64 - 1], pa.uint64()),
                'f16': pa.array([1.5, None, -0.25], pa.float16()),
                'f32': pa.array([0.1, None, -0.25], pa.float32()),
                'f64': pa.array([3.141592653589793, None, -1e300], pa.float64()),
                's': pa.array(['h\\u00e9llo "q"', None, ''], pa.string()),
                'ls': pa.array(['large', None, ''], pa.large_string()),
                'y': pa.array([b'\\x00\\x01\\xff', None, b''], pa.binary()),
                'ly': pa.array([b'\\x02', None, b''], pa.large_binary()),
                'fy': pa.array([b'abc', None, b'xyz'], pa.binary(3)),
                'b': pa.array([True, None, False], pa.bool_()),
                'd32': pa.array([18321, None, -1], pa.date32()),
                'd64': pa.array([18321 * 86400000, None, -86400000], pa.date64()),
                'ts_s': pa.array([1600000000, None, -1], pa.timestamp('s')),
                'ts_ms': pa.array([1600000000123, None, -1], pa.timestamp('ms')),
                'ts_us': pa.array([1600000000123456, None, -1], pa.timestamp('us')),
                'ts_ns': pa.array([1600000000123456789, None, -1001], pa.timestamp('ns')),
                'tz': pa.array([1600000000123456, None, 0], pa.timestamp('us', tz='Asia/Tokyo')),
                't32s': pa.array([33300, None, 86399], pa.time32('s')),
                't32ms': pa.array([33300123, None, 0], pa.time32('ms')),
                't64us': pa.array([33300123456, None, 86399999999], pa.time64('us')),
                't64ns': pa.array([33300123456789, None, 1], pa.time64('ns')),
                'dec': pa.array([Decimal('123.45'), None, Decimal('-0.01')], pa.decimal128(5, 2)),
                'dec256': pa.array([Decimal('1234567890123456789012345678901234567890.123'), None,
                                    Decimal('-1.000')], pa.decimal256(43, 3)),
                'n': pa.array([None, None, None], pa.null()),
                'l': pa.array([[1, None], None, []], pa.list_(pa.int64())),
                'll': pa.array([[1], None, [2, 3]], pa.large_list(pa.int32())),
                'fl': pa.array([[1, 2], None, [3, None]], pa.list_(pa.int16(), 2)),
                'st': pa.array([{'a': 1, 'z': 'x'}, None, {'a': None, 'z': 'y'}],
                               pa.struct([('a', pa.int64()), ('z', pa.string())])),
                'm': pa.array([[('k', 1.5)], None, []], pa.map_(pa.string(), pa.float64())),
                'nest': pa.array([[{'k': 1, 'v': ['a', None]}], None, [{'k': None, 'v': None}]],
                                 pa.list_(pa.struct([('k', pa.int32()), ('v', pa.list_(pa.string()))]))),
            })
            lines(table)
            codec = None if sys.argv[3] == 'none' else sys.argv[3]
            options = ipc.IpcWriteOptions(compression=codec)
            create = ipc.new_file if sys.argv[2] == 'file' else ipc.new_stream
            with create(sys.argv[1], table.schema, options=options) as writer:
                for batch in table.to_batches(max_chunksize=2):
                    writer.write_batch(batch)
            """;

    /**
     * The core type each column of {@link #WIDE} reads as.
     */
    private static final Map<String, DataType> WIDENED = widened();

    /**
     * The pyarrow type of each column of {@link #every()}, as written here.
     */
    private static final Map<String, String> WRITTEN = written();

    @TempDir
    private Path directory;

    private static Map<String, DataType> widened() {
        final var out = new LinkedHashMap<String, DataType>();
        out.put("i8", DataType.INT8);
        out.put("u8", DataType.INT16);
        out.put("i16", DataType.INT16);
        out.put("u16", DataType.INT32);
        out.put("i32", DataType.INT32);
        out.put("u32", DataType.INT64);
        out.put("i64", DataType.INT64);
        out.put("u64", DataType.DECIMAL);
        out.put("f16", DataType.FLOAT32);
        out.put("f32", DataType.FLOAT32);
        out.put("f64", DataType.FLOAT64);
        out.put("s", DataType.STRING);
        out.put("ls", DataType.STRING);
        out.put("y", DataType.BINARY);
        out.put("ly", DataType.BINARY);
        out.put("fy", DataType.BINARY);
        out.put("b", DataType.BOOLEAN);
        out.put("d32", DataType.DATE);
        out.put("d64", DataType.DATE);
        for (final var name : List.of("ts_s", "ts_ms", "ts_us", "ts_ns", "tz")) {
            out.put(name, DataType.TIMESTAMP);
        }
        for (final var name : List.of("t32s", "t32ms", "t64us", "t64ns")) {
            out.put(name, DataType.TIME);
        }
        out.put("dec", DataType.DECIMAL);
        out.put("dec256", DataType.DECIMAL);
        out.put("n", DataType.NULL);
        out.put("l", DataType.LIST);
        out.put("ll", DataType.LIST);
        out.put("fl", DataType.LIST);
        out.put("st", DataType.STRUCT);
        out.put("m", DataType.MAP);
        out.put("nest", DataType.LIST);
        return out;
    }

    private static Map<String, String> written() {
        final var out = new LinkedHashMap<String, String>();
        out.put("n", "null");
        out.put("b", "bool");
        out.put("i8", "int8");
        out.put("i16", "int16");
        out.put("i32", "int32");
        out.put("i64", "int64");
        out.put("f32", "float");
        out.put("f64", "double");
        out.put("s", "string");
        out.put("bin", "binary");
        out.put("d", "date32[day]");
        out.put("ts", "timestamp[us, tz=UTC]");
        out.put("t", "time64[us]");
        out.put("dec", "decimal128(10, 2)");
        out.put("wide", "decimal256(40, 3)");
        out.put("l", "list<element: int64>");
        out.put("st", "struct<a: int64, z: string>");
        out.put("m", "map<string, int64>");
        out.put("nest", "list<element: struct<k: int32, v: list<element: string>>>");
        return out;
    }

    static Stream<Arguments> formats() {
        return Stream.of(false, true).flatMap(stream -> Arrays.stream(ArrowCompression.values())
                .map(compression -> Arguments.of(stream, compression)));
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

    private static void pyarrow() {
        available("python3", "-I", "-c", "import pyarrow");
    }

    private static byte[] drain(final InputStream stream) {
        try (stream) {
            return stream.readAllBytes();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The lines {@code script} prints with {@code arguments}, after asserting that it succeeded.
     */
    private static List<String> python(final String script, final String... arguments) {
        final var command = new ArrayList<>(List.of("python3", "-I", "-c", script));
        command.addAll(List.of(arguments));
        try {
            final var process = new ProcessBuilder(command).start();
            process.getOutputStream().close();
            final var output = CompletableFuture.supplyAsync(() -> drain(process.getInputStream()));
            final var errors = CompletableFuture.supplyAsync(() -> drain(process.getErrorStream()));
            final var code = process.waitFor();
            assertEquals(0, code, () -> new String(errors.join(), StandardCharsets.UTF_8));
            return new String(output.join(), StandardCharsets.UTF_8).lines().toList();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    private static Table read(final String path) {
        return ok(READER.read(LOCAL, Location.file(path), ScanOptions.defaults()));
    }

    private static String codec(final ArrowCompression compression) {
        return compression.name().toLowerCase(Locale.ROOT);
    }

    /**
     * {@code value} of {@code field} as Python's {@code text} prints the value pyarrow decodes.
     */
    private static String text(final Object value, final Field field) {
        if (value == null) {
            return "null";
        }
        return switch (field.type()) {
            case NULL -> "null";
            case BOOLEAN, INT8, INT16, INT32, INT64 -> value.toString();
            case FLOAT32, FLOAT64 -> "d" + HexFormat.of().toHexDigits(Double.doubleToRawLongBits(
                    ((Number) value).doubleValue()));
            case STRING -> JSON.write(value);
            case BINARY -> "x" + HexFormat.of().formatHex((byte[]) value);
            case DATE, TIMESTAMP -> "t" + Conversions.micros((Instant) value);
            case TIME -> "u" + Conversions.micros((Duration) value);
            // Not in every(): the interval tests print their own form.
            case INTERVAL, UUID -> value.toString();
            case DECIMAL -> "n" + new BigDecimal((BigInteger) value, field.scale()).toPlainString();
            case LIST -> "[" + ((List<?>) value).stream().map(item -> text(item, field.children().getFirst()))
                    .collect(Collectors.joining(",")) + "]";
            case STRUCT -> "{" + field.children().stream().map(member -> JSON.write(member.name()) + ":"
                    + text(((Map<?, ?>) value).get(member.name()), member)).collect(Collectors.joining(",")) + "}";
            case MAP -> {
                final var pair = field.children().getFirst().children();
                yield "{" + ((Map<?, ?>) value).entrySet().stream().map(entry -> text(entry.getKey(),
                        pair.getFirst()) + ":" + text(entry.getValue(), pair.get(1)))
                        .collect(Collectors.joining(",")) + "}";
            }
        };
    }

    // The values of a column as Python's lines print them.
    private static String values(final Column column, final Field field) {
        return "[" + column.values().stream().map(value -> text(value, field)).collect(Collectors.joining(","))
                + "]";
    }

    private static Map<Object, Object> map(final Object... pairs) {
        final var out = new LinkedHashMap<Object, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put(pairs[i], pairs[i + 1]);
        }
        return out;
    }

    private static Column column(final String name, final DataType type, final Object... values) {
        return ok(ListColumn.of(name, type, Arrays.asList(values), true));
    }

    /**
     * Three rows of every core type, nested included, with nulls at each level; {@code DuckDBTests} reads it too.
     */
    static Table every() {
        final var day = Instant.parse("2024-02-29T00:00:00Z");
        final var moment = Instant.parse("2024-02-29T12:34:56.789012Z");
        final var fields = List.of(Field.of("n", DataType.NULL, true), Field.of("b", DataType.BOOLEAN, true),
                Field.of("i8", DataType.INT8, true), Field.of("i16", DataType.INT16, true),
                Field.of("i32", DataType.INT32, true), Field.of("i64", DataType.INT64, true),
                Field.of("f32", DataType.FLOAT32, true), Field.of("f64", DataType.FLOAT64, true),
                Field.of("s", DataType.STRING, true), Field.of("bin", DataType.BINARY, true),
                Field.of("d", DataType.DATE, true), Field.of("ts", DataType.TIMESTAMP, true),
                Field.of("t", DataType.TIME, true), Field.decimal("dec", 10, 2), Field.decimal("wide", 40, 3),
                Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT64, true))),
                Field.nested("st", DataType.STRUCT, List.of(Field.of("a", DataType.INT64, true),
                        Field.of("z", DataType.STRING, true))),
                Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT,
                        List.of(Field.of("key", DataType.STRING, false), Field.of("value", DataType.INT64, true)))
                        .withNullable(false))),
                Field.nested("nest", DataType.LIST, List.of(Field.nested("element", DataType.STRUCT,
                        List.of(Field.of("k", DataType.INT32, true), Field.nested("v", DataType.LIST,
                                List.of(Field.of("element", DataType.STRING, true))))))));
        final var columns = List.of(column("n", DataType.NULL, null, null, null),
                column("b", DataType.BOOLEAN, true, null, false), column("i8", DataType.INT8, -128L, null, 127L),
                column("i16", DataType.INT16, -32768L, null, 32767L),
                column("i32", DataType.INT32, (long) Integer.MIN_VALUE, null, (long) Integer.MAX_VALUE),
                column("i64", DataType.INT64, Long.MIN_VALUE, null, Long.MAX_VALUE),
                column("f32", DataType.FLOAT32, 1.5, null, -0.25),
                column("f64", DataType.FLOAT64, Math.PI, null, -1e300),
                column("s", DataType.STRING, "héllo \"q\"", null, ""),
                column("bin", DataType.BINARY, new byte[]{0, 1, -1}, null, new byte[0]),
                column("d", DataType.DATE, day, null, Instant.parse("1969-12-31T00:00:00Z")),
                column("ts", DataType.TIMESTAMP, moment, null, Instant.parse("1969-12-31T23:59:59.999999Z")),
                column("t", DataType.TIME, Duration.ofSeconds(3_661, 5_000), null, Duration.ZERO),
                column("dec", DataType.DECIMAL, BigInteger.valueOf(12_345), null, BigInteger.valueOf(-1)),
                column("wide", DataType.DECIMAL, new BigInteger("1234567890123456789012345678901234567890"), null,
                        BigInteger.valueOf(-1000)),
                column("l", DataType.LIST, Arrays.asList(1L, null), null, List.of()),
                column("st", DataType.STRUCT, map("a", 1L, "z", "x"), null, map("a", null, "z", "y")),
                column("m", DataType.MAP, map("k", 1L, "j", null), null, map()),
                column("nest", DataType.LIST, List.of(map("k", 1L, "v", Arrays.asList("a", null))), null,
                        List.of(map("k", null, "v", null))));
        return ok(Table.of("t", columns, new Schema(fields)));
    }

    private String path(final String name) {
        return directory.resolve(name).toString();
    }

    /**
     * Pyarrow reads every core type written here, as a file or a stream, under each codec.
     */
    @ParameterizedTest
    @MethodSource("formats")
    void testPyarrowReadsEveryCoreTypeWrittenHere(final boolean stream, final ArrowCompression compression) {
        pyarrow();
        final var file = path("every.arrow");
        final var table = every();
        ok(new ArrowWriter(ArrowOptions.builder().stream(stream).rows(2).compression(compression).build())
                .write(LOCAL, Location.file(file), table));
        final var expected = IntStream.range(0, table.schema().size()).mapToObj(i -> {
            final var field = table.schema().get(i);
            return field.name() + "\t" + WRITTEN.get(field.name()) + "\t" + values(table.column(i), field);
        }).toList();
        assertEquals(expected, python(READ, file, stream ? "stream" : "file"));
    }

    /**
     * What pyarrow writes in every Arrow type the reader maps, as a file or a stream, under each codec, reads here.
     */
    @ParameterizedTest
    @MethodSource("formats")
    void testTheReaderReadsEveryTypePyarrowWrites(final boolean stream, final ArrowCompression compression) {
        pyarrow();
        final var file = path("wide.arrow");
        final var lines = python(WIDE, file, stream ? "stream" : "file", codec(compression));
        final var table = read(file);
        assertEquals(List.copyOf(WIDENED.keySet()), table.schema().names());
        final var expected = new ArrayList<String>();
        final var actual = new ArrayList<String>();
        for (var i = 0; i < table.schema().size(); i++) {
            final var field = table.schema().get(i);
            assertEquals(WIDENED.get(field.name()), field.type(), field.name());
            final var line = lines.get(i).split("\t");
            expected.add(line[0] + " " + line[2]);
            actual.add(field.name() + " " + values(table.column(i), field));
        }
        assertEquals(expected, actual);
        assertEquals(20, table.schema().field("u64").orElseThrow().precision());
        assertEquals(43, table.schema().field("dec256").orElseThrow().precision());
        assertEquals(3, table.schema().field("dec256").orElseThrow().scale());
    }

    /**
     * Pyarrow reads an interval column written here, as a file or a stream, as {@code month_day_nano_interval} with
     * each value's months, days and nanoseconds.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPyarrowReadsAnIntervalColumnWrittenHere(final boolean stream) {
        pyarrow();
        final var file = path("interval.arrow");
        final var table = ok(Table.of("t", List.of(column("x", DataType.INTERVAL, new Interval(1, -2, 3), null,
                new Interval(-14, 30, -5_400_000_001L))), new Schema(
                        List.of(Field.of("x", DataType.INTERVAL,
                                true)))));
        ok(new ArrowWriter(ArrowOptions.builder().stream(stream).build()).write(LOCAL, Location.file(file), table));
        assertEquals(List.of("month_day_nano_interval", "1,-2,3000", "null", "-14,30,-5400000001000"),
                python("""
                        import sys, pyarrow as pa, pyarrow.ipc as ipc
                        source = pa.memory_map(sys.argv[1])
                        reader = ipc.open_stream(source) if sys.argv[2] == 'stream' else ipc.open_file(source)
                        table = reader.read_all()
                        print(table.schema.field('x').type)
                        for v in table.column('x').to_pylist():
                            print('null' if v is None else '%d,%d,%d' % (v.months, v.days, v.nanoseconds))
                        """, file, stream ? "stream" : "file"));
    }

    /**
     * A UUID column written here pyarrow reads as its {@code arrow.uuid} extension type; one pyarrow writes, with
     * {@code pa.uuid()}, reads here as UUID.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPyarrowReadsAndWritesAUUIDColumn(final boolean stream) {
        pyarrow();
        final var file = path("uuid.arrow");
        final var uuid = UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7");
        final var table = ok(Table.of("t", List.of(column("u", DataType.UUID, uuid, null)), new Schema(List.of(
                Field.of("u", DataType.UUID, true)))));
        ok(new ArrowWriter(ArrowOptions.builder().stream(stream).build()).write(LOCAL, Location.file(file), table));
        assertEquals(List.of("extension<arrow.uuid>", uuid.toString(), "null"), python("""
                import sys, pyarrow as pa, pyarrow.ipc as ipc
                source = pa.memory_map(sys.argv[1])
                reader = ipc.open_stream(source) if sys.argv[2] == 'stream' else ipc.open_file(source)
                table = reader.read_all()
                print(table.schema.field('u').type)
                for v in table.column('u').to_pylist():
                    print('null' if v is None else str(v))
                """, file, stream ? "stream" : "file"));
        final var written = path("pyarrow-uuid.arrow");
        python("""
                import sys, uuid, pyarrow as pa, pyarrow.ipc as ipc
                table = pa.table({"u": pa.array([uuid.UUID("f79c3e09-677c-4bbd-a479-3f349cb785e7").bytes, None],
                                                type=pa.uuid())})
                with pa.OSFile(sys.argv[1], "wb") as sink:
                    writer = ipc.new_stream(sink, table.schema) if sys.argv[2] == 'stream' \
                        else ipc.new_file(sink, table.schema)
                    writer.write_table(table)
                    writer.close()
                """, written, stream ? "stream" : "file");
        final var read = ok(new ArrowReader(ArrowOptions.builder().stream(stream).build()).read(LOCAL,
                Location.file(written), ScanOptions.defaults()));
        assertEquals(DataType.UUID, read.schema().fields().getFirst().type());
        assertEquals(Arrays.asList(uuid, null), read.column(0).values());
    }

    /**
     * A {@code month_day_nano_interval} pyarrow writes reads here as an interval, its nanoseconds as microseconds
     * truncated toward zero.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAnIntervalColumnPyarrowWritesReadsHere(final boolean stream) {
        pyarrow();
        final var file = path("interval.arrow");
        python("""
                import sys, pyarrow as pa, pyarrow.ipc as ipc
                values = [pa.MonthDayNano([1, -2, 3000]), None, pa.MonthDayNano([0, 0, 1500]),
                          pa.MonthDayNano([0, 0, -1500]), pa.MonthDayNano([-5, 7, -999])]
                table = pa.table({'x': pa.array(values, pa.month_day_nano_interval())})
                create = ipc.new_stream if sys.argv[2] == 'stream' else ipc.new_file
                with create(sys.argv[1], table.schema) as writer:
                    writer.write_table(table)
                """, file, stream ? "stream" : "file");
        final var column = read(file).column("x").value().orElseThrow();
        assertEquals(DataType.INTERVAL, column.type());
        assertEquals(Arrays.asList(new Interval(1, -2, 3), null, new Interval(0, 0, 1), new Interval(0, 0, -1),
                new Interval(-5, 7, 0)), column.values());
    }

    // A time column pyarrow writes reads here, one run per kind and unit.
    @ParameterizedTest
    @CsvSource({"time32, s", "time32, ms", "time64, ns"})
    void testLibbigdataReadsPyarrowArrowKindUnit(final String kind, final String unit) {
        pyarrow();
        final var file = path("theirs_" + unit + ".arrow");
        python("""
                import sys, datetime, pyarrow as pa
                values = [datetime.time(9, 15), None, datetime.time(23, 59, 59)]
                table = pa.table({'t': pa.array(values, getattr(pa, sys.argv[2])(sys.argv[3]))})
                with pa.OSFile(sys.argv[1], 'wb') as sink:
                    with pa.ipc.new_file(sink, table.schema) as writer:
                        writer.write_table(table)
                """, file, kind, unit);
        assertEquals(Arrays.asList(Duration.ofHours(9).plusMinutes(15), null, Duration.ofSeconds(86_399)),
                read(file).column("t").value().orElseThrow().values());
    }

    @Nested
    class ArrowIPCWithPyarrow {

        @Test
        void testPyarrowReadsOurDatesAndTimestamps() {
            pyarrow();
            final var file = path("ours.arrow");
            try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
                final var table = ok(engine.execute("SELECT DATE '2020-01-01' AS d, "
                        + "TIMESTAMP '2020-01-01 10:30:05' AS ts UNION ALL "
                        + "SELECT DATE '1969-12-31' AS d, TIMESTAMP '1969-12-31 23:59:59' AS ts"));
                ok(new ArrowWriter(ArrowOptions.defaults()).write(LOCAL, Location.file(file), table));
            }
            assertEquals(List.of("date32[day] ['2020-01-01', '1969-12-31']",
                    "['2020-01-01T10:30:05+00:00', '1969-12-31T23:59:59+00:00']"), python("""
                            import sys, pyarrow.ipc as ipc
                            t = ipc.open_file(sys.argv[1]).read_all()
                            print(t.schema.field("d").type, [str(v) for v in t.column("d").to_pylist()])
                            print([v.isoformat() for v in t.column("ts").to_pylist()])
                            """, file));
        }

        @Test
        void testWeReadPyarrowDate64AndEveryTimestampUnit() {
            pyarrow();
            final var file = path("theirs.arrow");
            python("""
                    import sys, datetime, pyarrow as pa, pyarrow.ipc as ipc
                    days = [datetime.date(2020, 1, 1), datetime.date(1969, 12, 31)]
                    at = [datetime.datetime(2020, 1, 1, 10, 30, 5), datetime.datetime(1969, 12, 31, 23, 59, 59)]
                    t = pa.table({
                      "d32": pa.array(days, pa.date32()),
                      "d64": pa.array(days, pa.date64()),
                      "s": pa.array(at, pa.timestamp("s")),
                      "ms": pa.array(at, pa.timestamp("ms")),
                      "us": pa.array(at, pa.timestamp("us")),
                      "ns": pa.array(at, pa.timestamp("ns")),
                    })
                    with ipc.new_file(sys.argv[1], t.schema) as w:
                      w.write_table(t)
                    """, file);
            final var table = read(file);
            final var days = List.of(Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("1969-12-31T00:00:00Z"));
            final var at = List.of(Instant.parse("2020-01-01T10:30:05Z"), Instant.parse("1969-12-31T23:59:59Z"));
            assertEquals(days, table.column("d32").value().orElseThrow().values());
            assertEquals(days, table.column("d64").value().orElseThrow().values());
            for (final var unit : List.of("s", "ms", "us", "ns")) {
                assertEquals(at, table.column(unit).value().orElseThrow().values(), unit);
            }
        }

        @Test
        void testWeReadPyarrowDecimal32AndDecimal64() {
            pyarrow();
            final var file = path("narrow.arrow");
            python("""
                    import sys, pyarrow as pa, pyarrow.ipc as ipc
                    from decimal import Decimal
                    t = pa.table({
                      "d32": pa.array([Decimal('123.45'), None, Decimal('-0.01')], pa.decimal32(5, 2)),
                      "d64": pa.array([Decimal('123456789.123'), Decimal('-1.000'), None], pa.decimal64(12, 3)),
                    })
                    with ipc.new_file(sys.argv[1], t.schema) as w:
                      w.write_table(t)
                    """, file);
            final var table = read(file);
            assertEquals(Arrays.asList(BigInteger.valueOf(12_345), null, BigInteger.valueOf(-1)),
                    table.column("d32").value().orElseThrow().values());
            assertEquals(Arrays.asList(BigInteger.valueOf(123_456_789_123L), BigInteger.valueOf(-1_000), null),
                    table.column("d64").value().orElseThrow().values());
            assertEquals(5, table.schema().field("d32").orElseThrow().precision());
            assertEquals(3, table.schema().field("d64").orElseThrow().scale());
        }

        @Test
        void testADictionaryEncodedColumnReadsAsItsValues() {
            pyarrow();
            final var file = path("dictionary.arrow");
            python("""
                    import sys, pyarrow as pa, pyarrow.ipc as ipc
                    t = pa.table({"c": pa.array(["a", "b", "a"]).dictionary_encode()})
                    with ipc.new_file(sys.argv[1], t.schema) as w:
                      w.write_table(t)
                    """, file);
            // Dictionary batches are read, so the column reads as its values.
            assertEquals(List.of("a", "b", "a"), read(file).column("c").value().orElseThrow().values());
        }

        @Test
        void testPyarrowReadsOurIPCStreamCompressedOrNot() {
            pyarrow();
            final var rows = IntStream.range(0, 5).mapToObj(i -> {
                final var row = new LinkedHashMap<String, Object>();
                row.put("id", (long) i);
                row.put("name", "n" + i);
                return row;
            }).toList();
            final var table = ok(Table.rows("t", rows));
            for (final var compression : ArrowCompression.values()) {
                final var file = path("ours." + codec(compression) + ".arrows");
                ok(new ArrowWriter(ArrowOptions.builder().stream(true).rows(2).compression(compression).build())
                        .write(LOCAL, Location.file(file), table));
                assertEquals(List.of("[2, 2, 1] 5", "['n4']"), python("""
                        import sys, pyarrow.ipc as ipc
                        reader = ipc.open_stream(sys.argv[1])
                        batches = list(reader)
                        print([b.num_rows for b in batches], sum(b.num_rows for b in batches))
                        print(batches[-1].column(1).to_pylist())
                        """, file), compression.name());
            }
        }

        @Test
        void testWeReadPyarrowsIPCStreamCompressedOrNot() {
            pyarrow();
            for (final var compression : List.of("none", "lz4", "zstd")) {
                final var file = path("theirs." + compression + ".arrows");
                python("""
                        import sys, pyarrow as pa, pyarrow.ipc as ipc
                        table = pa.table({"id": [1, 2, 3, 4], "s": ["a", None, "c", "d"]})
                        codec = None if sys.argv[2] == "none" else sys.argv[2]
                        options = ipc.IpcWriteOptions(compression=codec)
                        with ipc.new_stream(sys.argv[1], table.schema, options=options) as writer:
                            for batch in table.to_batches(max_chunksize=3):
                                writer.write_batch(batch)
                        """, file, compression);
                final var table = read(file);
                assertEquals(List.of(1L, 2L, 3L, 4L), table.column("id").value().orElseThrow().values(), compression);
                assertEquals(Arrays.asList("a", null, "c", "d"), table.column("s").value().orElseThrow().values());
            }
        }
    }

    @Nested
    class NanosecondTimestampConversion {

        // A timestamp[ns] pyarrow writes reads truncated to microseconds.
        @Test
        void testTimestampFromEpochNanosTruncatesToMicroseconds() {
            pyarrow();
            final var file = path("nanos.arrow");
            python("""
                    import sys, pyarrow as pa, pyarrow.ipc as ipc
                    t = pa.table({"ts": pa.array([1500000000123456789], pa.timestamp("ns"))})
                    with ipc.new_file(sys.argv[1], t.schema) as w:
                      w.write_table(t)
                    """, file);
            final var value = (Instant) read(file).column("ts").value().orElseThrow().value(0);
            assertEquals(1500000000123456L, Conversions.micros(value));
            assertEquals(Instant.ofEpochSecond(1_500_000_000L, 123_456_000L), value);
        }
    }
}
