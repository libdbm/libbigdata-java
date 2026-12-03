package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * DuckDB's {@code read_avro} (its {@code avro} extension, through the {@code duckdb} command) against this module:
 * DuckDB reads the {@code Table} files written here with the values written, and {@code DESCRIBE} of the
 * files written here and of the fixtures gives the types of the mapping, but for the departures {@link #DEPARTURES}
 * lists. Skipped, saying why, when the extension does not load: it is never installed here, since installing it
 * downloads it, so it must already be in DuckDB's extension directory for the version of the {@code duckdb} command.
 */
class DuckDBTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final String FIXTURES = "src/test/resources/com/libdbm/bigdata/format/avro/";

    /**
     * Loads the extension, never installing it.
     */
    private static final String LOAD = "SET autoinstall_known_extensions = false; LOAD avro;\n";

    /**
     * The types DuckDB 1.5.5 reads differently from the mapping here, as rewrites of the mapping's DuckDB names: a
     * decimal is BLOB (its bytes), a {@code null} column INTEGER, Iceberg's array of key and value records a MAP, and
     * a record with no fields INTEGER.
     */
    private static final List<Map.Entry<Pattern, String>> DEPARTURES = List.of(
            Map.entry(Pattern.compile("DECIMAL\\(\\d+,\\d+\\)"), "BLOB"),
            Map.entry(Pattern.compile("\\bNULL\\b"), "INTEGER"),
            Map.entry(Pattern.compile("STRUCT\\(key (\\w+), value (\\w+)\\)\\[\\]"), "MAP($1, $2)"),
            Map.entry(Pattern.compile("STRUCT\\(\\)"), "INTEGER"));

    /**
     * Every type DuckDB reads, the local timestamps left out: DuckDB 1.5.5 rejects them.
     */
    private static final String TYPES = """
            {"type":"record","name":"r","fields":[
              {"name":"b","type":"boolean"},
              {"name":"i","type":"int"},
              {"name":"l","type":"long"},
              {"name":"f","type":"float"},
              {"name":"d","type":"double"},
              {"name":"by","type":"bytes"},
              {"name":"fx","type":{"type":"fixed","name":"four","size":4}},
              {"name":"s","type":"string"},
              {"name":"e","type":{"type":"enum","name":"colour","symbols":["RED","GREEN"]}},
              {"name":"u","type":{"type":"string","logicalType":"uuid"}},
              {"name":"dt","type":{"type":"int","logicalType":"date"}},
              {"name":"tsm","type":{"type":"long","logicalType":"timestamp-millis"}},
              {"name":"tsu","type":{"type":"long","logicalType":"timestamp-micros"}},
              {"name":"tm","type":{"type":"int","logicalType":"time-millis"}},
              {"name":"tu","type":{"type":"long","logicalType":"time-micros"}},
              {"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},
              {"name":"decf","type":{"type":"fixed","name":"wide","size":9,"logicalType":"decimal",
                "precision":20,"scale":4}},
              {"name":"arr","type":{"type":"array","items":"int"}},
              {"name":"m","type":{"type":"map","values":"float"}},
              {"name":"rec","type":{"type":"record","name":"inner","fields":[
                {"name":"x","type":"int"},{"name":"y","type":["null","string"]}]}},
              {"name":"n","type":"null"},
              {"name":"ni","type":["null","int"]},
              {"name":"nn","type":["null"]},
              {"name":"nd","type":["null",{"type":"bytes","logicalType":"decimal","precision":5,"scale":1}]},
              {"name":"na","type":["null",{"type":"array","items":["null","int"]}]}
            ]}""";

    private static boolean loads;

    @TempDir
    private Path directory;

    @BeforeAll
    static void setup() {
        loads = probe();
    }

    static boolean probe() {
        try {
            final var process = new ProcessBuilder("duckdb", "-c", LOAD).redirectErrorStream(true)
                    .redirectOutput(Redirect.DISCARD).start();
            return process.waitFor() == 0;
        } catch (final IOException error) {
            return false;
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static void loaded() {
        assumeTrue(loads, "DuckDB's avro extension does not load: the duckdb command is missing, or the extension "
                + "is not in its extension directory for its version (this test never downloads it)");
    }

    private static Map<String, Object> record(final boolean nulls) {
        final var record = new HashMap<String, Object>();
        record.put("b", true);
        record.put("i", 7);
        record.put("l", 1L << 40);
        record.put("f", 1.5f);
        record.put("d", 2.25);
        record.put("by", new byte[]{1, 2});
        record.put("fx", new byte[]{9, 8, 7, 6});
        record.put("s", "text");
        record.put("e", "GREEN");
        record.put("u", "00000000-0000-0000-0000-000000000001");
        record.put("dt", Instant.parse("2024-03-01T00:00:00Z"));
        record.put("tsm", Instant.parse("2024-03-01T12:34:56.789Z"));
        record.put("tsu", Instant.parse("2024-03-01T12:34:56.789012Z"));
        record.put("tm", Duration.ofMillis(45_296_789));
        record.put("tu", Duration.ofNanos(45_296_789_012_000L));
        record.put("dec", new Decimal(BigInteger.valueOf(-12_345), 2));
        record.put("decf", new Decimal(new BigInteger("12345678901234567890"), 4));
        record.put("arr", List.of(1, 2, 3));
        record.put("m", new LinkedHashMap<>(Map.of("k", 0.5f)));
        final var inner = new HashMap<String, Object>();
        inner.put("x", 4);
        inner.put("y", nulls ? null : "why");
        record.put("rec", inner);
        record.put("n", null);
        record.put("ni", nulls ? null : 5);
        record.put("nn", null);
        record.put("nd", nulls ? null : new Decimal(BigInteger.valueOf(123), 1));
        final var items = new ArrayList<Integer>();
        items.add(1);
        items.add(null);
        record.put("na", nulls ? null : items);
        return record;
    }

    /**
     * Asserts that DuckDB's {@code DESCRIBE} of the file at {@code path} gives the types of the mapping here.
     */
    private static void describes(final String path) {
        final var schema = ok(new AvroReader(AvroOptions.defaults()).schema(LOCAL, Location.file(path),
                ScanOptions.defaults()));
        final var expected = expected(schema);
        final var found = duckdb("SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_avro('" + path
                + "'))").stream().map(line -> line.replace("\"", "")).toList();
        assertEquals(expected, found);
    }

    private static List<String> expected(final Schema schema) {
        return schema.fields().stream().map(field -> {
            var type = duck(field);
            for (final var departure : DEPARTURES) {
                type = departure.getKey().matcher(type).replaceAll(departure.getValue());
            }
            return field.name() + "\t" + type;
        }).toList();
    }

    /**
     * DuckDB's name for the type of {@code field}.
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
            case TIMESTAMP -> "TIMESTAMP";
            case TIME -> "TIME";
            case INTERVAL -> "INTERVAL";
            case UUID -> "UUID";
            case DECIMAL -> "DECIMAL(" + field.precision() + "," + field.scale() + ")";
            case NULL -> "NULL";
            case LIST -> duck(field.children().getFirst()) + "[]";
            case MAP -> {
                final var entry = field.children().getFirst().children();
                yield "MAP(" + duck(entry.getFirst()) + ", " + duck(entry.get(1)) + ")";
            }
            case STRUCT -> field.children().stream().map(child -> child.name() + " " + duck(child))
                    .collect(Collectors.joining(", ", "STRUCT(", ")"));
        };
    }

    static List<String> duckdb(final String sql) {
        try {
            final var process = new ProcessBuilder("duckdb", "-list", "-separator", "\t", "-noheader").start();
            final var output = CompletableFuture.supplyAsync(() -> drain(process.getInputStream()));
            final var errors = CompletableFuture.supplyAsync(() -> drain(process.getErrorStream()));
            try (var stdin = process.getOutputStream()) {
                stdin.write((LOAD + sql + ";\n").getBytes(StandardCharsets.UTF_8));
            }
            final var code = process.waitFor();
            assertEquals(0, code, () -> sql + ": " + errors.join());
            return output.join().lines().toList();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    private static String drain(final InputStream stream) {
        try (stream) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The file of {@link #TYPES}, read here as a table and written from it under {@code codec}.
     */
    private Location written(final AvroCodec codec) {
        final var records = Location.file(directory.resolve("records.avro").toString());
        ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, records, TYPES, List.of(record(false),
                record(true))));
        final var table = ok(new AvroReader(AvroOptions.defaults()).read(LOCAL, records, ScanOptions.defaults()));
        final var location = Location.file(directory.resolve("types.avro").toString());
        ok(new AvroWriter(AvroOptions.builder().codec(codec).build()).write(LOCAL, location, table));
        return location;
    }

    // DuckDB 1.5.5 rejects zstandard: "File header contains an unknown codec".
    @ParameterizedTest
    @EnumSource(value = AvroCodec.class, names = {"NULL", "DEFLATE", "SNAPPY"})
    void testDuckDBReadsATableFileWrittenHere(final AvroCodec codec) {
        loaded();
        final var location = written(codec);
        final var columns = "b, i, l, f, d, hex(\"by\"), hex(fx), s, e, u, dt, tsm, tsu, tm, tu, arr, m, rec, n, ni, "
                + "nn, na";
        assertEquals(List.of(
                "true\t7\t1099511627776\t1.5\t2.25\t0102\t09080706\ttext\tGREEN\t"
                        + "00000000-0000-0000-0000-000000000001\t2024-03-01\t2024-03-01 12:34:56.789\t"
                        + "2024-03-01 12:34:56.789012\t12:34:56.789\t12:34:56.789012\t[1, 2, 3]\t{k=0.5}\t"
                        + "{'x': 4, 'y': why}\tNULL\t5\tNULL\t[1, NULL]",
                "true\t7\t1099511627776\t1.5\t2.25\t0102\t09080706\ttext\tGREEN\t"
                        + "00000000-0000-0000-0000-000000000001\t2024-03-01\t2024-03-01 12:34:56.789\t"
                        + "2024-03-01 12:34:56.789012\t12:34:56.789\t12:34:56.789012\t[1, 2, 3]\t{k=0.5}\t"
                        + "{'x': 4, 'y': NULL}\tNULL\tNULL\tNULL\tNULL"),
                duckdb("SELECT " + columns + " FROM read_avro('" + location.path() + "')"));
        // The decimals DuckDB reads as their two's-complement bytes, as written.
        assertEquals(List.of("CFC7\t00AB54A98CEB1F0AD2\t7B", "CFC7\t00AB54A98CEB1F0AD2\tNULL"),
                duckdb("SELECT hex(dec), hex(decf), hex(nd) FROM read_avro('" + location.path() + "')"));
    }

    /**
     * A file of many blocks written here by the stream write.
     */
    @ParameterizedTest
    @EnumSource(value = AvroCodec.class, names = {"NULL", "DEFLATE", "SNAPPY"})
    void testDuckDBReadsAMultiBlockFileWrittenHere(final AvroCodec codec) {
        loaded();
        final var location = Location.file(directory.resolve("blocks.avro").toString());
        ok(new AvroWriter(AvroOptions.builder().codec(codec).rows(4).build()).write(LOCAL, location, null,
                Stream.of(Result.ok(SinkTests.rows(0, 9)), Result.ok(SinkTests.rows(9, 16)))));
        try {
            assertEquals(7, SinkTests.blocks(Files.readAllBytes(Path.of(location.path()))).size());
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
        // The ids 0 to 24 in order, and every seventh name null.
        assertEquals(List.of("25\t300\t21\ttrue"), duckdb("SELECT count(*), sum(id), count(name), "
                + "list(id) = range(25) FROM read_avro('" + location.path() + "')"));
    }

    @Test
    void testDuckDBDescribesAFileWrittenHereAsItMapsHere() {
        loaded();
        final var location = written(AvroCodec.NULL);
        describes(location.path());
    }

    @ParameterizedTest
    @ValueSource(strings = {"logical_types.avro",
            "iceberg/spark_deletes/metadata/snap-6783476913561710261-1-7878c789-7a99-4ee6-8c32-c4aae06a6572.avro",
            "iceberg/spark_deletes/metadata/7878c789-7a99-4ee6-8c32-c4aae06a6572-m0.avro",
            "iceberg/pyiceberg_written/metadata/f5e707cd-de86-4ece-ad7a-aad1f7334a34-m0.avro"})
    void testDuckDBDescribesAFixtureAsItMapsHere(final String fixture) {
        loaded();
        describes(Path.of(FIXTURES + fixture).toAbsolutePath().toString());
    }
}
