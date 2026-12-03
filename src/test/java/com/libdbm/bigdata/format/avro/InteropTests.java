package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Interoperability with fastavro ({@code python3}), as parquet's {@code InteropTests} are with pyarrow: a fastavro
 * file of logical types read here; and a file of
 * every Avro type and logical type written here under each codec, read by fastavro, which must see the values
 * written, and written again by fastavro under the same codec, which this reader must read as it read the original.
 * Values are compared as text, floats by their bits. Each test is skipped when {@code python3} with fastavro is not
 * found, and a codec when fastavro lacks its library (fastavro 1.12 reads zstandard only with
 * {@code backports.zstd} before Python 3.14).
 */
class InteropTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final AvroReader READER = new AvroReader(AvroOptions.defaults());

    private static final Map<String, Boolean> AVAILABLE = new ConcurrentHashMap<>();

    /**
     * A fastavro script: one record of a date, a timestamp-micros and a decimal(5, 2), written to argv[1].
     */
    private static final String LOGICAL = """
            import sys, datetime, decimal
            import fastavro
            schema = {"type": "record", "name": "L", "fields": [
                {"name": "d", "type": {"type": "int", "logicalType": "date"}},
                {"name": "ts", "type": {"type": "long", "logicalType": "timestamp-micros"}},
                {"name": "amt", "type": {"type": "bytes", "logicalType": "decimal", "precision": 5, "scale": 2}}]}
            records = [{
                "d": datetime.date(2021, 1, 2),
                "ts": datetime.datetime(2021, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
                "amt": decimal.Decimal("123.45"),
            }]
            with open(sys.argv[1], "wb") as fh:
                fastavro.writer(fh, fastavro.parse_schema(schema), records)
            """;

    /**
     * Prints each record of argv[1] in the form {@link #text(Object)} writes, then writes the records to argv[2]
     * under the codec argv[3] with fastavro's writer.
     */
    private static final String ROUND = """
            import sys, json, struct, datetime, decimal, uuid
            import fastavro
            UTC = datetime.timezone.utc
            def text(v):
                if v is None:
                    return 'null'
                if isinstance(v, bool):
                    return 'true' if v else 'false'
                if isinstance(v, int):
                    return str(v)
                if isinstance(v, float):
                    return 'd' + struct.pack('>d', v).hex()
                if isinstance(v, str):
                    return json.dumps(v, ensure_ascii=False)
                if isinstance(v, uuid.UUID):
                    return json.dumps(str(v))
                if isinstance(v, bytes):
                    return 'x' + v.hex()
                if isinstance(v, decimal.Decimal):
                    return 'n' + format(v, 'f')
                if isinstance(v, datetime.datetime):
                    epoch = datetime.datetime(1970, 1, 1, tzinfo=UTC if v.tzinfo else None)
                    return 't' + str((v - epoch) // datetime.timedelta(microseconds=1))
                if isinstance(v, datetime.date):
                    return 't' + str((v - datetime.date(1970, 1, 1)).days * 86400000000)
                if isinstance(v, datetime.time):
                    return 'u' + str(((v.hour * 60 + v.minute) * 60 + v.second) * 1000000 + v.microsecond)
                if isinstance(v, dict):
                    return '{' + ','.join(json.dumps(k, ensure_ascii=False) + ':' + text(x) for k, x in v.items()) + '}'
                if isinstance(v, list):
                    return '[' + ','.join(text(x) for x in v) + ']'
                return 'unknown ' + repr(v)
            with open(sys.argv[1], 'rb') as fh:
                reader = fastavro.reader(fh)
                schema = reader.writer_schema
                codec = reader.codec
                records = list(reader)
            print(codec)
            for record in records:
                print(text(record))
            with open(sys.argv[2], 'wb') as fh:
                fastavro.writer(fh, fastavro.parse_schema(schema), records, codec=sys.argv[3])
            """;

    /**
     * Every Avro type: the primitives, the complex types, a union, and every logical type the reader reads.
     */
    private static final String SCHEMA = """
            {"type": "record", "name": "all", "namespace": "test", "fields": [
              {"name": "n", "type": "null"},
              {"name": "b", "type": "boolean"},
              {"name": "i", "type": "int"},
              {"name": "l", "type": "long"},
              {"name": "f", "type": "float"},
              {"name": "d", "type": "double"},
              {"name": "y", "type": "bytes"},
              {"name": "s", "type": "string"},
              {"name": "x", "type": {"type": "fixed", "name": "four", "size": 4}},
              {"name": "e", "type": {"type": "enum", "name": "colour", "symbols": ["RED", "GREEN", "BLUE"]}},
              {"name": "a", "type": {"type": "array", "items": "long"}},
              {"name": "m", "type": {"type": "map", "values": "string"}},
              {"name": "r", "type": {"type": "record", "name": "inner", "fields": [
                {"name": "k", "type": "int"}, {"name": "v", "type": ["null", "string"]}]}},
              {"name": "rs", "type": {"type": "array", "items": "inner"}},
              {"name": "u", "type": ["null", "long", "string"]},
              {"name": "date", "type": {"type": "int", "logicalType": "date"}},
              {"name": "tsm", "type": {"type": "long", "logicalType": "timestamp-millis"}},
              {"name": "tsu", "type": {"type": "long", "logicalType": "timestamp-micros"}},
              {"name": "ltm", "type": {"type": "long", "logicalType": "local-timestamp-millis"}},
              {"name": "ltu", "type": {"type": "long", "logicalType": "local-timestamp-micros"}},
              {"name": "tm", "type": {"type": "int", "logicalType": "time-millis"}},
              {"name": "tu", "type": {"type": "long", "logicalType": "time-micros"}},
              {"name": "dec", "type": {"type": "bytes", "logicalType": "decimal", "precision": 9, "scale": 2}},
              {"name": "fix", "type": {"type": "fixed", "name": "money", "size": 8, "logicalType": "decimal",
                "precision": 18, "scale": 4}},
              {"name": "id", "type": {"type": "string", "logicalType": "uuid"}},
              {"name": "on", "type": ["null", {"type": "int", "logicalType": "date"}]}]}
            """;

    @TempDir
    private Path directory;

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

    private static void fastavro() {
        available("python3", "-I", "-c", "import fastavro");
    }

    /**
     * Skips the test unless fastavro reads {@code codec}: its block reader is not the missing-library stub.
     */
    private static void fastavro(final AvroCodec codec) {
        fastavro();
        available("python3", "-I", "-c", "import sys, fastavro._read as r; "
                + "sys.exit(0 if r.BLOCK_READERS['" + codec.label() + "'].__name__ != 'missing' else 1)");
    }

    private static byte[] drain(final Location location) {
        try {
            return Files.readAllBytes(Path.of(location.path()));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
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

    /**
     * {@code value} as {@link #ROUND} prints the value fastavro decodes.
     */
    private static String text(final Object value) {
        return switch (value) {
            case null -> "null";
            case Boolean flag -> flag.toString();
            case Integer number -> number.toString();
            case Long number -> number.toString();
            case Float number -> "d" + HexFormat.of().toHexDigits(Double.doubleToRawLongBits(number));
            case Double number -> "d" + HexFormat.of().toHexDigits(Double.doubleToRawLongBits(number));
            case String string -> JSON.write(string);
            // As fastavro's uuid: its text.
            case UUID uuid -> JSON.write(uuid.toString());
            case Decimal number -> "n" + new BigDecimal(number.unscaled(), number.scale()).toPlainString();
            case Instant at -> "t" + Conversions.micros(at);
            case Duration at -> "u" + Conversions.micros(at);
            case byte[] bytes -> "x" + HexFormat.of().formatHex(bytes);
            case List<?> list -> "[" + list.stream().map(InteropTests::text).collect(Collectors.joining(",")) + "]";
            case Map<?, ?> map -> "{" + map.entrySet().stream()
                    .map(entry -> text(entry.getKey()) + ":" + text(entry.getValue()))
                    .collect(Collectors.joining(",")) + "}";
            default -> "?" + value.getClass().getSimpleName();
        };
    }

    private static Map<String, Object> record(final Object... pairs) {
        final var out = new LinkedHashMap<String, Object>();
        for (var index = 0; index < pairs.length; index += 2) {
            out.put((String) pairs[index], pairs[index + 1]);
        }
        return out;
    }

    /**
     * Three records over {@link #SCHEMA}: extremes, nulls, empty collections, negatives and pre-epoch times.
     */
    private static List<Map<String, Object>> records() {
        return List.of(
                record("n", null, "b", true, "i", Integer.MAX_VALUE, "l", Long.MIN_VALUE, "f", 1.5f, "d", -0.0,
                        "y", new byte[]{0, 1, (byte) 0xFF}, "s", "héllo 😀 \"q\"",
                        "x", new byte[]{1, 2, 3, 4}, "e", "GREEN", "a", List.of(1L, -2L, Long.MAX_VALUE),
                        "m", record("k", "v", "é", ""), "r", record("k", 7, "v", "seven"),
                        "rs", List.of(record("k", 1, "v", null), record("k", 2, "v", "two")), "u", 42L,
                        "date", Instant.parse("2021-01-02T00:00:00Z"), "tsm", Instant.parse("2021-01-02T03:04:05.678Z"),
                        "tsu", Instant.parse("2021-01-02T03:04:05.678901Z"),
                        "ltm", Instant.parse("1969-12-31T23:59:59.999Z"),
                        "ltu", Instant.parse("2000-02-29T12:00:00.000001Z"), "tm", Duration.ofMillis(45_296_789),
                        "tu", Duration.ofNanos(86_399_999_999_000L), "dec", new Decimal(BigInteger.valueOf(-12345), 2),
                        "fix", new Decimal(new BigInteger("123456789012345678"), 4),
                        "id", "6f1c9a52-7d2e-4b8a-9c3f-0e1d2a3b4c5d", "on", Instant.parse("1900-01-01T00:00:00Z")),
                record("n", null, "b", false, "i", Integer.MIN_VALUE, "l", 0L, "f", Float.MIN_VALUE,
                        "d", Double.MAX_VALUE, "y", new byte[0], "s", "", "x", new byte[]{0, 0, 0, 0}, "e", "RED",
                        "a", List.of(), "m", record(), "r", record("k", -1, "v", null), "rs", List.of(), "u", "text",
                        "date", Instant.parse("1969-07-20T00:00:00Z"), "tsm", Instant.parse("1960-01-01T00:00:00Z"),
                        "tsu", Instant.parse("1970-01-01T00:00:00Z"), "ltm", Instant.parse("2038-01-19T03:14:08Z"),
                        "ltu", Instant.parse("1969-12-31T23:59:59.999999Z"), "tm", Duration.ZERO, "tu", Duration.ZERO,
                        "dec", new Decimal(BigInteger.ZERO, 2), "fix", new Decimal(BigInteger.valueOf(-1), 4),
                        "id", "00000000-0000-0000-0000-000000000000", "on", null),
                record("n", null, "b", true, "i", 0, "l", 1L, "f", -0.0f, "d", Math.PI, "y", new byte[]{42},
                        "s", "tab\there\nnewline", "x", new byte[]{-1, -1, -1, -1}, "e", "BLUE", "a", List.of(0L),
                        "m", record("a", "1", "b", "2"), "r", record("k", 0, "v", ""),
                        "rs", List.of(record("k", 3, "v", "three")), "u", null,
                        "date", Instant.parse("9999-12-31T00:00:00Z"), "tsm", Instant.parse("2262-04-11T23:47:16.854Z"),
                        "tsu", Instant.parse("1677-09-21T00:12:43.145225Z"),
                        "ltm", Instant.parse("1970-01-01T00:00:00.001Z"),
                        "ltu", Instant.parse("1970-01-01T00:00:00Z"), "tm", Duration.ofMillis(86_399_999),
                        "tu", Duration.ofNanos(1_000), "dec", new Decimal(BigInteger.valueOf(999_999_999), 2),
                        "fix", new Decimal(new BigInteger("-999999999999999999"), 4),
                        "id", "ffffffff-ffff-ffff-ffff-ffffffffffff", "on", Instant.parse("1970-01-01T00:00:00Z")));
    }

    private String path(final String name) {
        return directory.resolve(name).toString();
    }

    @Test
    void testLibbigdataReadsFastavroLogicalTypedOCF() {
        fastavro();
        final var file = path("logical.avro");
        python(LOGICAL, file);
        final var rows = ok(READER.read(LOCAL, Location.file(file)));
        final var row = rows.getFirst();
        assertInstanceOf(Instant.class, row.get("d"));
        assertInstanceOf(Instant.class, row.get("ts"));
        assertEquals("123.45", new BigDecimal(((Decimal) row.get("amt")).unscaled(), 2).toPlainString());
        // The values and the decimal's scale.
        assertEquals(Instant.parse("2021-01-02T00:00:00Z"), row.get("d"));
        assertEquals(Instant.parse("2021-01-02T03:04:05Z"), row.get("ts"));
        assertEquals(new Decimal(BigInteger.valueOf(12345), 2), row.get("amt"));
    }

    @ParameterizedTest
    @EnumSource(AvroCodec.class)
    void testFastavroReadsEveryTypeWrittenHereAndWritesItBack(final AvroCodec codec) {
        fastavro(codec);
        final var written = path("written.avro");
        final var back = path("back.avro");
        final var records = records();
        ok(new AvroWriter(AvroOptions.builder().codec(codec).build()).write(LOCAL, Location.file(written), SCHEMA,
                records));
        final var expected = new ArrayList<String>();
        expected.add(codec.label());
        records.forEach(record -> expected.add(text(record)));
        assertEquals(expected, python(ROUND, written, back, codec.label()), "fastavro's read");
        final var read = ok(READER.read(LOCAL, Location.file(back)));
        assertEquals(expected.subList(1, expected.size()), read.stream().map(InteropTests::text).toList(),
                "the read of fastavro's file");
    }

    /**
     * A file of many blocks written here by the stream write, read by fastavro with the
     * records written, and read here again after fastavro writes it back, under null, deflate and snappy.
     */
    @ParameterizedTest
    @EnumSource(value = AvroCodec.class, names = {"NULL", "DEFLATE", "SNAPPY"})
    void testFastavroReadsAMultiBlockFileWrittenHere(final AvroCodec codec) {
        fastavro(codec);
        final var written = Location.file(path("blocks.avro"));
        final var back = path("back.avro");
        final var writer = new AvroWriter(AvroOptions.builder().codec(codec).rows(4).build());
        ok(writer.write(LOCAL, written, null, Stream.of(Result.ok(SinkTests.rows(0, 9)),
                Result.ok(SinkTests.rows(9, 16)))));
        assertEquals(List.of(4L, 4L, 1L, 4L, 4L, 4L, 4L), SinkTests.blocks(drain(written)));
        final var expected = new ArrayList<String>();
        expected.add(codec.label());
        SinkTests.rows(0, 25).rows().forEach(record -> expected.add(text(record)));
        assertEquals(expected, python(ROUND, written.path(), back, codec.label()), "fastavro's read");
        assertEquals(SinkTests.rows(0, 25).rows(), ok(READER.read(LOCAL, Location.file(back))));
    }

    /**
     * A table of every core type with an Avro form, nested and nullable, written here and read by fastavro.
     */
    @ParameterizedTest
    @EnumSource(AvroCodec.class)
    void testFastavroReadsATableWrittenHere(final AvroCodec codec) {
        fastavro(codec);
        final var written = path("table.avro");
        final var back = path("back.avro");
        final var schema = new Schema(List.of(Field.of("b", DataType.BOOLEAN, false), Field.of("i", DataType.INT32),
                Field.of("f", DataType.FLOAT32, false), Field.of("s", DataType.STRING),
                Field.of("t", DataType.TIMESTAMP, false), Field.of("dt", DataType.DATE),
                Field.of("tm", DataType.TIME, false), Field.decimal("d", 9, 2), Field.of("n", DataType.NULL),
                Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.FLOAT32, true))),
                Field.nested("r", DataType.STRUCT, List.of(Field.of("x", DataType.INT64, false),
                        Field.nested("y", DataType.STRUCT, List.of(Field.decimal("z", 5, 1)))))));
        final var row = new LinkedHashMap<String, Object>();
        row.put("b", true);
        row.put("i", -5L);
        row.put("f", 1.5);
        row.put("s", "h\u00e9llo");
        row.put("t", Instant.parse("2021-01-02T03:04:05.678901Z"));
        row.put("dt", Instant.parse("1969-07-20T00:00:00Z"));
        row.put("tm", Duration.ofNanos(86_399_999_999_000L));
        row.put("d", new Decimal(BigInteger.valueOf(-12_345), 2));
        row.put("l", List.of(0.25));
        row.put("r", Map.of("x", 7L, "y", Map.of("z", BigInteger.valueOf(-99))));
        final var other = Map.of("b", false, "f", 0.0, "t", Instant.EPOCH, "tm", Duration.ZERO);
        final var table = ok(Table.rows("t", List.of(row, other), schema));
        ok(new AvroWriter(AvroOptions.builder().codec(codec).build()).write(LOCAL, Location.file(written), table));
        final var expected = new ArrayList<String>();
        expected.add(codec.label());
        ok(READER.read(LOCAL, Location.file(written))).forEach(record -> expected.add(text(record)));
        assertEquals(3, expected.size());
        assertEquals(expected, python(ROUND, written, back, codec.label()), "fastavro's read");
        assertEquals(ok(READER.read(LOCAL, Location.file(written), ScanOptions.defaults())).rows().toString(),
                ok(READER.read(LOCAL, Location.file(back), ScanOptions.defaults())).rows().toString(),
                "the table read of fastavro's file");
    }

    /**
     * Fastavro and DuckDB read a file of two list-of-struct columns whose
     * element records are each named within their column.
     */
    @Test
    void testFastavroAndDuckDBReadTwoColumnsOfOneElementShape() {
        fastavro();
        assumeTrue(DuckDBTests.probe(), "DuckDB's avro extension does not load");
        final var written = path("t.avro");
        final var schema = new Schema(List.of(NamesTests.list("a"), NamesTests.list("b")));
        final var row = Map.<String, Object>of("a", List.of(Map.of("x", 1L)), "b", List.of(Map.of("x", 2L)));
        ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, Location.file(written), ok(Table.rows("t",
                List.of(row), schema))));
        final var fast = python("""
                import json, sys, fastavro
                with open(sys.argv[1], "rb") as f:
                    print(json.dumps(list(fastavro.reader(f))))
                """, written);
        assertEquals(List.of(row), ok(JSON.parse(fast.getLast())));
        assertEquals(List.of("1\t2"), DuckDBTests.duckdb("SELECT a[1].x AS a, b[1].x AS b FROM read_avro('"
                + written + "')"));
    }
}
