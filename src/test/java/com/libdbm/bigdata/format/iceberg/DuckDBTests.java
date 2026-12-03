package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.iceberg.DMLInteropTests.duckdb;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * DuckDB's {@code iceberg} extension reading tables written here: a table partitioned by each transform,
 * a table after expiry, every scalar and nested type with the values written, the bounds written here pruning files
 * and Spark's {@code spark_deletes} fixture read in place with {@code allow_moved_paths}; the tables
 * after each DML strategy are {@link DMLInteropTests}'. {@code DESCRIBE} gives the types this library reads but for
 * the departures {@link #DEPARTURES} lists; a {@code uuid} column reads alike both ways. The {@code duckdb}
 * command on the path (1.5.5, extension 45163a28) loads the extension with autoinstall off, so each test is skipped,
 * saying why, when the extension is not in DuckDB's extension directory for its version (this test never installs
 * it).
 */
@Tag("interop")
@Timeout(120)
class DuckDBTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final IcebergWriter WRITER = new IcebergWriter(IcebergOptions.defaults());

    /**
     * The types DuckDB reads differently from this library, as rewrites of this library's types in DuckDB's names: a
     * TIMESTAMP is this library's {@code timestamptz}, which DuckDB reads as TIMESTAMP WITH TIME ZONE
     * (the same instants).
     */
    private static final List<Map.Entry<Pattern, String>> DEPARTURES = List.of(
            Map.entry(Pattern.compile("\\bTIMESTAMP\\b"), "TIMESTAMP WITH TIME ZONE"));
    /**
     * A {@code uuid} column, three rows appended by pyiceberg as a 16-byte {@code fixed}, at argv[1].
     */
    private static final String UUID = """
            import sys, uuid
            import pyarrow as pa
            from pyiceberg.catalog.sql import SqlCatalog
            from pyiceberg.schema import Schema
            from pyiceberg.types import NestedField, LongType, UUIDType
            warehouse = sys.argv[1]
            catalog = SqlCatalog("ice", **{"uri": f"sqlite:///{warehouse}/catalog.db",
                                           "warehouse": f"file://{warehouse}"})
            catalog.create_namespace_if_not_exists("db")
            schema = Schema(NestedField(1, "id", LongType(), required=True),
                            NestedField(2, "u", UUIDType(), required=False))
            table = catalog.create_table("db.t", schema=schema, location=f"{warehouse}/t")
            table.append(pa.Table.from_pylist([{"id": i, "u": uuid.UUID(int=i).bytes} for i in (1, 2, 3)],
                                              schema=table.schema().as_arrow()))
            """;
    @TempDir
    Path temporary;
    private Path directory;

    private static Table read(final Location root) {
        return ok(new IcebergReader(IcebergOptions.defaults()).read(LOCAL, root, ScanOptions.defaults()));
    }

    /**
     * The rows of {@code columns} DuckDB reads from the table at {@code root}, each cast to VARCHAR, sorted.
     */
    private static List<String> scan(final Location root, final String columns) {
        return duckdb("SELECT COLUMNS(*)::VARCHAR FROM (SELECT " + columns + " FROM iceberg_scan('" + root.path()
                + "')) ORDER BY ALL").stream().sorted().toList();
    }

    /**
     * {@code columns} of {@code table}'s rows, each as DuckDB casts a plain scalar to VARCHAR, the rows sorted.
     */
    private static List<String> plain(final Table table, final String... columns) {
        return table.rows().stream().map(row -> List.of(columns).stream().map(column -> {
            final var value = row.get(column);
            return switch (value) {
                case null -> "NULL";
                case Instant at when table.schema().field(column).orElseThrow().type() == DataType.DATE -> at.toString()
                        .substring(0, 10);
                case Instant at -> at.toString().replace('T', ' ').replace("Z", "+00");
                default -> String.valueOf(value);
            };
        }).collect(Collectors.joining("\t"))).sorted().toList();
    }

    private static Table table(final List<Field> fields, final List<Map<String, Object>> rows) {
        return ok(Table.rows("t", rows, new Schema(fields)));
    }

    /**
     * One row of {@code values}, alternating names and values.
     */
    private static Map<String, Object> row(final Object... values) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < values.length; i += 2) {
            row.put((String) values[i], values[i + 1]);
        }
        return row;
    }

    /**
     * Rows {@code from} to {@code to} - 1 of a table with a value of each type that has bounds or a transform.
     */
    static Table typed(final long from, final long to) {
        final var fields = List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING),
                Field.decimal("amount", 10, 2), Field.of("day", DataType.DATE), Field.of("ts", DataType.TIMESTAMP),
                Field.of("raw", DataType.BINARY));
        final var rows = new ArrayList<Map<String, Object>>();
        for (var id = from; id < to; id++) {
            rows.add(row("id", id, "name", "n" + id, "amount", BigInteger.valueOf(id * 101),
                    "day", Instant.parse("2024-01-01T00:00:00Z").plus(Duration.ofDays(id * 20)),
                    "ts", Instant.parse("2024-01-01T00:00:00Z").plus(Duration.ofHours(id * 30)),
                    "raw", new byte[]{(byte) id, 1}));
        }
        return table(fields, rows);
    }

    /**
     * The files DuckDB's plan reads for {@code where} over the table at {@code root}.
     */
    private static String files(final Location root, final String where) {
        final var plan = String.join("\n", duckdb("EXPLAIN ANALYZE SELECT * FROM iceberg_scan('" + root.path()
                + "') WHERE " + where));
        final var matcher = Pattern.compile("Total Files Read: (\\d+)").matcher(plan);
        assertTrue(matcher.find(), plan);
        return matcher.group(1);
    }

    /**
     * Every scalar and nested type, with extremes, nulls, -0.0 and NaN.
     */
    static Table every() {
        final var fields = List.of(Field.of("id", DataType.INT64, false), Field.of("b", DataType.BOOLEAN),
                Field.of("i32", DataType.INT32), Field.of("f32", DataType.FLOAT32), Field.of("f64", DataType.FLOAT64),
                Field.of("s", DataType.STRING), Field.of("y", DataType.BINARY), Field.of("d", DataType.DATE),
                Field.of("t", DataType.TIME), Field.of("ts", DataType.TIMESTAMP), Field.decimal("dec", 10, 2),
                Field.decimal("big", 38, 6),
                Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT64))),
                Field.nested("st", DataType.STRUCT, List.of(Field.of("a", DataType.INT64), Field.of("z",
                        DataType.STRING))),
                Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT, List.of(
                        Field.of("key", DataType.STRING, false), Field.of("value", DataType.INT64))).withNullable(
                                false))));
        final var big = BigInteger.TEN.pow(37).subtract(BigInteger.ONE);
        return table(fields, List.of(
                row("id", 1L, "b", true, "i32", (long) Integer.MIN_VALUE, "f32", 1.5, "f64", -0.0,
                        "s", "héllo \"q\"", "y", new byte[]{0, 1, (byte) 0xFF},
                        "d", Instant.parse("2024-02-29T00:00:00Z"), "t", Duration.ofMinutes(9 * 60 + 15),
                        "ts", Instant.parse("2024-02-29T12:34:56.789012Z"), "dec", BigInteger.valueOf(12_345),
                        "big", big, "l", List.of(1L, 2L), "st", Map.of("a", 1L, "z", "x"), "m", Map.of("k", 1L)),
                row("id", 2L, "b", null, "i32", null, "f32", null, "f64", null, "s", null, "y", null, "d", null,
                        "t", null, "ts", null, "dec", null, "big", null, "l", null, "st", null, "m", null),
                row("id", 3L, "b", false, "i32", (long) Integer.MAX_VALUE, "f32", -0.25, "f64", Double.NaN,
                        "s", "", "y", new byte[0], "d", Instant.parse("1969-12-31T00:00:00Z"),
                        "t", Duration.ofSeconds(86_399).plusNanos(5_000),
                        "ts", Instant.parse("1969-12-31T23:59:59.999999Z"), "dec", BigInteger.valueOf(-1),
                        "big", big.negate(), "l", List.of(), "st", row("a", null, "z", "y"), "m", Map.of())));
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

    /**
     * The rows this library reads of the table at {@code root}, as {@code <id>\t<u>\tUUID}, by id.
     */
    private static List<String> rows(final Location root) {
        return ok(new IcebergReader(IcebergOptions.defaults()).read(LOCAL, root, ScanOptions.defaults())).rows()
                .stream().sorted(Comparator.comparing(row -> (Long) row.get("id"))).map(row -> row.get("id") + "\t"
                        + row.get("u") + "\tUUID")
                .toList();
    }

    @BeforeEach
    void setup() throws IOException {
        directory = temporary.toRealPath();
        DMLInteropTests.duckdb();
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    @Test
    void testDuckDBReadsSparkDeletesInPlaceWithMovedPaths() throws URISyntaxException {
        final var fixture = Path.of(Objects.requireNonNull(DuckDBTests.class.getResource("README.md")).toURI())
                .resolveSibling("spark_deletes");
        final var root = Location.file(fixture.toString());
        final var expected = plain(read(root), "id", "name", "p");
        assertEquals(10, expected.size());
        assertEquals(expected, duckdb("SELECT COLUMNS(*)::VARCHAR FROM iceberg_scan('" + fixture
                + "', allow_moved_paths = true)").stream().sorted().toList());
    }

    @ParameterizedTest(name = "{1} of {0}")
    @CsvSource({"name, identity", "id, bucket[8]", "name, truncate[2]", "ts, year", "ts, month", "ts, day",
            "ts, hour", "day, month", "amount, truncate[50]", "raw, bucket[3]", "name, void"})
    void testDuckDBReadsATablePartitionedByEachTransform(final String column, final String transform) {
        final var root = at("t");
        ok(WRITER.write(LOCAL, root, typed(0, 1)));
        Tables.respec(directory.resolve("t"), List.of(List.of(column, transform, "part")));
        ok(WRITER.write(LOCAL, root, typed(1, 9)));
        final var expected = plain(read(root), "id", "name", "amount", "day", "ts");
        assertEquals(9, expected.size());
        assertEquals(expected, scan(root, "id, name, amount, day, ts"));
    }

    @Test
    void testDuckDBReadsATableAfterExpiry() {
        final var root = at("expired");
        for (var i = 0L; i < 4; i++) {
            ok(WRITER.write(LOCAL, root, typed(i * 3, i * 3 + 3)));
        }
        assertEquals(3, ok(WRITER.expire(LOCAL, root, 1, null)));
        assertEquals(List.of("12"), duckdb("SELECT count(*) FROM iceberg_scan('" + root.path() + "')"));
        assertEquals(plain(read(root), "id", "name"), scan(root, "id, name"));
        assertEquals(List.of("1"), duckdb("SELECT count(*) FROM iceberg_snapshots('" + root.path() + "')"));
    }

    @Test
    void testDuckDBPrunesFilesByTheBoundsWrittenHere() {
        final var root = at("bounds");
        for (var file = 0L; file < 3; file++) {
            ok(WRITER.write(LOCAL, root, typed(file * 3, file * 3 + 3)));
        }
        // Row 4's value of each column, which only the second file's bounds hold.
        assertEquals(List.of("1", "1", "1", "1", "1", "1"), List.of(files(root, "id = 4"),
                files(root, "name = 'n4'"), files(root, "amount = 4.04"), files(root, "day = DATE '2024-03-21'"),
                files(root, "ts = TIMESTAMPTZ '2024-01-06 00:00:00+00'"), files(root, "raw = '\\x04\\x01'::BLOB")));
        assertEquals(List.of("4"), duckdb("SELECT id FROM iceberg_scan('" + root.path() + "') WHERE amount = 4.04"));
    }

    @Test
    void testDuckDBReadsEveryTypeWrittenHere() {
        final var root = at("every");
        ok(WRITER.write(LOCAL, root, every()));
        assertEquals(List.of(
                "1\ttrue\t-2147483648\t1.5\t-0.0\théllo \"q\"\t\\x00\\x01\\xFF\t2024-02-29\t09:15:00\t"
                        + "2024-02-29 12:34:56.789012+00\t123.45\t9999999999999999999999999999999.999999\t[1, 2]\t"
                        + "{'a': 1, 'z': x}\t{k=1}",
                "2\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL",
                "3\tfalse\t2147483647\t-0.25\tnan\t\t\t1969-12-31\t23:59:59.000005\t1969-12-31 23:59:59.999999+00\t"
                        + "-0.01\t-9999999999999999999999999999999.999999\t[]\t{'a': NULL, 'z': y}\t{}"),
                duckdb("SELECT COLUMNS(*)::VARCHAR FROM iceberg_scan('" + root.path() + "') ORDER BY id"));
    }

    @Test
    void testDuckDBDescribesATableWrittenHereAsThisLibraryReadsIt() {
        final var root = at("every");
        ok(WRITER.write(LOCAL, root, every()));
        final var expected = read(root).schema().fields().stream().map(field -> {
            var type = duck(field);
            for (final var departure : DEPARTURES) {
                type = departure.getKey().matcher(type).replaceAll(departure.getValue());
            }
            return field.name() + "\t" + type;
        }).toList();
        assertEquals(expected, duckdb("SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM iceberg_scan('"
                + root.path() + "'))").stream().map(line -> line.replace("\"", "")).toList());
    }

    /**
     * A {@code uuid} table this library created, appended to and rewrote by a DELETE ({@link UUIDTests#lifecycle})
     * reads in DuckDB as UUID, with the values this library reads.
     */
    @Test
    void testDuckDBReadsAUuidColumnThisLibraryWroteAndRewrote() {
        final var root = UUIDTests.lifecycle(directory.resolve("strings"), false);
        assertEquals(LongStream.of(1, 3, 4).mapToObj(id -> id + "\t" + UUIDTests.text(id) + "\tUUID").toList(),
                duckdb("SELECT id, u, typeof(u) FROM iceberg_scan('" + root.path() + "') ORDER BY id"));
        assertEquals(LongStream.of(1, 3, 4).mapToObj(id -> id + "\t" + UUIDTests.text(id) + "\tUUID").toList(),
                rows(root));
    }

    /**
     * A {@code uuid} column another engine writes, a 16-byte {@code fixed}: DuckDB and this library read it as the
     * same UUIDs. pyiceberg's catalog writes no version hint, so DuckDB reads its newest metadata file. Skipped
     * without pyiceberg to write it.
     */
    @Test
    void testDuckDBAndThisLibraryReadAPyicebergUuidColumnAlike() {
        assumeTrue(DMLInteropTests.available("python3", "-I", "-c", "import pyiceberg, pyarrow, sqlalchemy"),
                "pyiceberg, pyarrow or sqlalchemy is not available in python3");
        DMLInteropTests.python(UUID, directory.toString());
        final var expected = LongStream.of(1, 2, 3).mapToObj(id -> id + "\t" + UUIDTests.text(id) + "\tUUID")
                .toList();
        assertEquals(expected, duckdb("SELECT id, u, typeof(u) FROM iceberg_scan('" + Tables.latest(directory
                .resolve("t")) + "') ORDER BY id"));
        assertEquals(expected, rows(at("t")));
    }
}
