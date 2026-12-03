package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Checkpoints;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.DeleteTests.mutations;
import static com.libdbm.bigdata.format.delta.MergeTests.pair;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.UpdateTests.set;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * DuckDB's {@code delta} extension reading tables written here: deletion vectors from
 * DELETE, UPDATE and MERGE, partitions (null, date, integer and escaped string values), both {@code TIME} forms,
 * every scalar and nested type with the values written, the statistics pruning files (by the bounds the readers
 * use: no timestamp bound), and a
 * table with a Parquet checkpoint; {@code DESCRIBE} gives the types of the mapping but for the
 * departures {@link #DEPARTURES} lists. Each test runs on two readers: the {@code duckdb} command on the path (1.5.5,
 * extension 45c4087) and the Python {@code duckdb} module in {@code python3 -I} (1.5.5, extension 45c4087). The
 * extension is loaded with autoinstall off, so a reader is skipped, saying why, when the extension is not in DuckDB's
 * extension directory for its version (this test never installs it).
 */
@Tag("interop")
@Timeout(120)
class DuckDBTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    /**
     * Loads the extension, never installing it, and reads times at UTC.
     */
    private static final String LOAD = "SET autoinstall_known_extensions = false; LOAD delta; SET TimeZone = 'UTC';";

    /**
     * Runs each statement of argv[1] (split on ";\n") and prints the last one's rows, tab separated.
     */
    private static final String PYTHON = """
            import sys, duckdb
            connection = duckdb.connect()
            statements = [text for text in sys.argv[1].split(';\\n') if text.strip()]
            for statement in statements[:-1]:
                connection.execute(statement)
            for row in connection.execute(statements[-1]).fetchall():
                print('\\t'.join('NULL' if value is None else str(value) for value in row))
            """;

    /**
     * The types DuckDB reads differently from the mapping here, as rewrites of the mapping's DuckDB names: a
     * TIMESTAMP is Delta's {@code timestamp}, which DuckDB reads as TIMESTAMP WITH TIME ZONE (the same instants), and
     * a {@code TIME} column is its stored type, BIGINT or VARCHAR (Delta has no time type).
     */
    private static final List<Map.Entry<Pattern, String>> DEPARTURES = List.of(
            Map.entry(Pattern.compile("\\bTIMESTAMP\\b"), "TIMESTAMP WITH TIME ZONE"),
            Map.entry(Pattern.compile("\\bTIME\\b(?! ZONE)"), "BIGINT"));

    private static final Map<String, Boolean> LOADS = new ConcurrentHashMap<>();

    @TempDir
    Path temporary;

    private Path directory;

    /**
     * Skips the test unless {@code reader} loads the extension.
     */
    private static void loaded(final String reader) {
        assumeTrue(LOADS.computeIfAbsent(reader, DuckDBTests::probe), "DuckDB's delta extension does not load in "
                + (reader.equals("cli") ? "the duckdb command" : "python3's duckdb module") + ": DuckDB or the "
                + "module is missing, or the extension is not in its extension directory for its version (this test "
                + "never installs it)");
    }

    private static boolean probe(final String reader) {
        final var command = reader.equals("cli") ? List.of("duckdb", "-c", LOAD)
                : List.of("python3", "-I", "-c", PYTHON, LOAD.replace("; ", ";\n") + ";\nSELECT 1");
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

    /**
     * The rows {@code reader} prints for {@code sql}, tab separated, after asserting that it succeeded.
     */
    private static List<String> duckdb(final String reader, final String sql) {
        final var script = LOAD.replace("; ", ";\n") + ";\n" + sql;
        final var command = reader.equals("cli") ? List.of("duckdb", "-list", "-separator", "\t", "-noheader")
                : List.of("python3", "-I", "-c", PYTHON, script);
        try {
            final var process = new ProcessBuilder(command).start();
            final var output = CompletableFuture.supplyAsync(() -> drain(process.getInputStream()));
            final var errors = CompletableFuture.supplyAsync(() -> drain(process.getErrorStream()));
            try (var stdin = process.getOutputStream()) {
                if (reader.equals("cli")) {
                    stdin.write((script + ";\n").getBytes(StandardCharsets.UTF_8));
                }
            }
            if (!process.waitFor(100, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new AssertionError(sql + ": DuckDB did not finish");
            }
            assertEquals(0, process.exitValue(), () -> sql + ": " + errors.join());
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
     * Every column of the table at {@code root} as text, the rows sorted, as {@code reader} reads them.
     */
    private static List<String> scan(final String reader, final Location root, final String columns) {
        return duckdb(reader, "SELECT COLUMNS(*)::VARCHAR FROM (SELECT " + columns + " FROM delta_scan('"
                + root.path() + "')) ORDER BY ALL").stream().sorted().toList();
    }

    private static Table table(final List<Field> fields, final List<Map<String, Object>> rows) {
        return ReaderTests.table(new Schema(fields), rows);
    }

    private static Table read(final Location root) {
        return ok(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, root, ScanOptions.defaults()));
    }

    /**
     * {@code columns} of {@code table}'s rows, each as DuckDB casts a plain scalar to VARCHAR, the rows sorted.
     */
    private static List<String> plain(final Table table, final String... columns) {
        return table.rows().stream().map(row -> List.of(columns).stream().map(column -> {
            final var value = row.get(column);
            return switch (value) {
                case null -> "NULL";
                case Decimal number -> number.toString();
                case Instant at -> at.toString().substring(0, 10);
                default -> String.valueOf(value);
            };
        }).collect(Collectors.joining("\t"))).sorted().toList();
    }

    private static Table ids(final long from, final long to) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = from; i < to; i++) {
            rows.add(row("id", i, "name", "n" + i));
        }
        return table(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING)), rows);
    }

    /**
     * Every scalar and nested type, with extremes, nulls, -0.0 and NaN.
     */
    private static Table every() {
        final var fields = List.of(Field.of("id", DataType.INT64, false), Field.of("b", DataType.BOOLEAN),
                Field.of("i8", DataType.INT8), Field.of("i16", DataType.INT16), Field.of("i32", DataType.INT32),
                Field.of("f32", DataType.FLOAT32), Field.of("f64", DataType.FLOAT64), Field.of("s", DataType.STRING),
                Field.of("y", DataType.BINARY), Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP),
                Field.decimal("dec", 10, 2), Field.decimal("big", 38, 6),
                Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT64))),
                Field.nested("st", DataType.STRUCT, List.of(Field.of("a", DataType.INT64), Field.of("z",
                        DataType.STRING))),
                Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT, List.of(
                        Field.of("key", DataType.STRING, false), Field.of("value", DataType.INT64))).withNullable(
                                false))));
        final var big = BigInteger.TEN.pow(37).subtract(BigInteger.ONE);
        return table(fields, List.of(
                row("id", 1L, "b", true, "i8", -128L, "i16", -32_768L, "i32", (long) Integer.MIN_VALUE, "f32", 1.5,
                        "f64", -0.0, "s", "héllo \"q\"", "y", new byte[]{0, 1, (byte) 0xFF},
                        "d", Instant.parse("2024-02-29T00:00:00Z"), "ts", Instant.parse("2024-02-29T12:34:56.789012Z"),
                        "dec", BigInteger.valueOf(12_345), "big", big, "l", List.of(1L, 2L),
                        "st", Map.of("a", 1L, "z", "x"), "m", Map.of("k", 1L)),
                row("id", 2L, "b", null, "i8", null, "i16", null, "i32", null, "f32", null, "f64", null, "s", null,
                        "y", null, "d", null, "ts", null, "dec", null, "big", null, "l", null, "st", null, "m", null),
                row("id", 3L, "b", false, "i8", 127L, "i16", 32_767L, "i32", (long) Integer.MAX_VALUE,
                        "f32", -0.25, "f64", Double.NaN, "s", "", "y", new byte[0],
                        "d", Instant.parse("1969-12-31T00:00:00Z"), "ts", Instant.parse("1969-12-31T23:59:59.999999Z"),
                        "dec", BigInteger.valueOf(-1), "big", big.negate(), "l", List.of(),
                        "st", row("a", null, "z", "y"), "m", Map.of())));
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
     * The {@code Scanning Files: n/m} DuckDB's plan reports for {@code where} over the table at {@code root}.
     */
    private static String files(final String reader, final Location root, final String where) {
        final var plan = String.join("\n", duckdb(reader, "EXPLAIN ANALYZE SELECT * FROM delta_scan('" + root.path()
                + "') WHERE " + where));
        final var matcher = Pattern.compile("Scanning Files: (\\d+/\\d+)").matcher(plan);
        assertTrue(matcher.find(), plan);
        return matcher.group(1);
    }

    @BeforeEach
    void setup() throws IOException {
        directory = temporary.toRealPath();
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"cli", "python"})
    void testDuckDBReadsDeletionVectorsFromDeleteUpdateAndMerge(final String reader) throws IOException {
        loaded(reader);
        final var root = at("vectors");
        ok(WRITER.write(LOCAL, root, ids(0, 50)));
        ok(WRITER.write(LOCAL, root, ids(50, 100)));
        VectorRuleTests.vectors(LOCAL, root);
        ok(mutations(LOCAL, root).delete(id(value -> value % 3 == 0), null));
        ok(mutations(LOCAL, root).update(id(value -> value % 10 == 1), Map.of("name", set("name", DataType.STRING,
                row -> "u" + row.get("id"))), null));
        ok(mutations(LOCAL, root).merge(ids(95, 105), List.of("id"), Map.of("name", pair("name", DataType.STRING,
                (target, source) -> "m" + source.get("id"))), false, true));
        try (var files = Files.list(directory.resolve("vectors"))) {
            assertTrue(files.anyMatch(file -> file.getFileName().toString().startsWith("deletion_vector_")));
        }
        final var expected = plain(read(root), "id", "name");
        assertEquals(73, expected.size());
        assertEquals(expected, scan(reader, root, "id, name"));
    }

    /**
     * One DELETE over three files packs their vectors into one {@code .bin}, each at its own offset
     * (as Spark packs them), and DuckDB reads each at its offset.
     */
    @ParameterizedTest
    @ValueSource(strings = {"cli", "python"})
    void testDuckDBReadsDeletionVectorsPackedAStatement(final String reader) {
        loaded(reader);
        final var root = at("packed");
        for (var file = 0L; file < 3; file++) {
            ok(WRITER.write(LOCAL, root, ids(file * 10, file * 10 + 10)));
        }
        VectorRuleTests.vectors(LOCAL, root);
        ok(mutations(LOCAL, root).delete(id(value -> value % 10 == 3 || value % 10 == 8), null));
        final var vectors = ok(new DeltaLog(LOCAL, root).snapshot(null, null)).files().stream()
                .map(DeltaLog.Add::vector).toList();
        assertEquals(3, vectors.size());
        assertEquals(1, vectors.stream().map(DeltaLog.Vector::path).distinct().count());
        assertEquals(3, vectors.stream().map(DeltaLog.Vector::offset).distinct().count());
        final var expected = plain(read(root), "id", "name");
        assertEquals(24, expected.size());
        assertEquals(expected, scan(reader, root, "id, name"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"cli", "python"})
    void testDuckDBReadsPartitionsWrittenHere(final String reader) {
        loaded(reader);
        final var root = at("partitions");
        final var fields = List.of(Field.of("id", DataType.INT64, false), Field.of("region", DataType.STRING),
                Field.of("d", DataType.DATE), Field.of("n", DataType.INT32));
        final var regions = List.of("eu", "a b", "x/y", "50%", "k=v", "é", "");
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 10; i++) {
            rows.add(row("id", (long) i, "region", i < regions.size() ? regions.get(i) : null,
                    "d", i % 4 == 3 ? null : Instant.parse("2024-01-15T00:00:00Z").plus(Duration.ofDays(i % 2)),
                    "n", i % 5 == 4 ? null : (long) (i % 3 - 1)));
        }
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("region", "d", "n")).build()).write(LOCAL, root,
                table(fields, rows)));
        final var expected = plain(read(root), "id", "region", "d", "n");
        assertEquals(10, expected.size());
        assertEquals(expected, scan(reader, root, "id, region, d, n"));
    }

    /**
     * DuckDB reads the same partition rows: the texts {@code "null"}
     * and {@code "__HIVE_DEFAULT_PARTITION__"} read back as text, and a NULL (written as JSON null) as NULL.
     */
    @ParameterizedTest
    @ValueSource(strings = {"cli", "python"})
    void testDuckDBReadsTheSameRows(final String reader) {
        loaded(reader);
        final var root = at("strings");
        final var values = Arrays.asList("null", "__HIVE_DEFAULT_PARTITION__", null, "x");
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build()).write(LOCAL, root,
                PartitionStringTests.rows(values)));
        assertEquals(List.of("0\tnull", "1\t__HIVE_DEFAULT_PARTITION__", "2\tNULL", "3\tx"),
                scan(reader, root, "id, p"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"cli", "python"})
    void testDuckDBReadsBothTIMEFormsAsTheirStoredType(final String reader) {
        loaded(reader);
        final var fields = List.of(Field.of("id", DataType.INT64, false), Field.of("t", DataType.TIME));
        final var rows = List.of(row("id", 1L, "t", Duration.ofMinutes(9 * 60 + 15)), row("id", 2L, "t", null),
                row("id", 3L, "t", Duration.ofSeconds(86_399).plusNanos(5_000)));
        for (final var form : TimeForm.values()) {
            final var root = at("time_" + form.name());
            ok(new DeltaWriter(DeltaOptions.builder().time(form).build()).write(LOCAL, root, table(fields, rows)));
            assertEquals(List.of("id\tBIGINT", "t\t" + (form == TimeForm.MICROS ? "BIGINT" : "VARCHAR")),
                    duckdb(reader, "SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM delta_scan('"
                            + root.path() + "'))"));
            assertEquals(form == TimeForm.MICROS ? List.of("1\t33300000000", "2\tNULL", "3\t86399000005")
                    : List.of("1\t09:15:00.000000", "2\tNULL", "3\t23:59:59.000005"), scan(reader, root, "id, t"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"cli", "python"})
    void testDuckDBReadsEveryTypeWrittenHere(final String reader) {
        loaded(reader);
        final var root = at("every");
        ok(WRITER.write(LOCAL, root, every()));
        assertEquals(List.of(
                "1\ttrue\t-128\t-32768\t-2147483648\t1.5\t-0.0\théllo \"q\"\t\\x00\\x01\\xFF\t2024-02-29\t"
                        + "2024-02-29 12:34:56.789012+00\t123.45\t9999999999999999999999999999999.999999\t[1, 2]\t"
                        + "{'a': 1, 'z': x}\t{k=1}",
                "2\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL\tNULL",
                "3\tfalse\t127\t32767\t2147483647\t-0.25\tnan\t\t\t1969-12-31\t1969-12-31 23:59:59.999999+00\t-0.01\t"
                        + "-9999999999999999999999999999999.999999\t[]\t{'a': NULL, 'z': y}\t{}"),
                duckdb(reader, "SELECT COLUMNS(*)::VARCHAR FROM delta_scan('" + root.path() + "') ORDER BY id"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"cli", "python"})
    void testDuckDBDescribesATableWrittenHereAsItMapsHere(final String reader) {
        loaded(reader);
        final var root = at("every");
        final var table = every();
        ok(WRITER.write(LOCAL, root, table));
        final var expected = table.schema().fields().stream().map(field -> {
            var type = duck(field);
            for (final var departure : DEPARTURES) {
                type = departure.getKey().matcher(type).replaceAll(departure.getValue());
            }
            return field.name() + "\t" + type;
        }).toList();
        assertEquals(expected, duckdb(reader, "SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM "
                + "delta_scan('" + root.path() + "'))").stream().map(line -> line.replace("\"", "")).toList());
    }

    @ParameterizedTest
    @ValueSource(strings = {"cli", "python"})
    void testDuckDBPrunesFilesByTheStatisticsWrittenHere(final String reader) {
        loaded(reader);
        final var root = at("stats");
        final var fields = List.of(Field.of("id", DataType.INT64, false), Field.decimal("dec", 10, 2),
                Field.of("s", DataType.STRING), Field.of("ts", DataType.TIMESTAMP), Field.of("d", DataType.DATE));
        for (var file = 0L; file < 3; file++) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = file * 10; i < file * 10 + 10; i++) {
                rows.add(row("id", i, "dec", BigInteger.valueOf(i * 1_000 - 5), "s", "s" + (char) ('a' + file),
                        "ts", Instant.parse("2024-01-01T00:00:00Z").plus(Duration.ofDays(file * 100 + i)),
                        "d", Instant.parse("2000-01-01T00:00:00Z").plus(Duration.ofDays(file * 400))));
            }
            ok(WRITER.write(LOCAL, root, table(fields, rows)));
        }
        // A decimal bound is a JSON number. Neither reader prunes by a timestamp bound; both prune by the decimal
        // bound at 1.5.5 (extension 45c4087). The 1.4.1 extension (03aaf0f) prunes by no decimal bound, as for a
        // delta-rs table.
        final var expected = List.of("1/3", "1/3", "3/3", "1/3");
        assertEquals(expected, List.of(files(reader, root, "dec > 199.00"),
                files(reader, root, "s = 'sb'"), files(reader, root, "ts >= TIMESTAMPTZ '2024-04-15 00:00:00+00'"),
                files(reader, root, "d = DATE '2000-01-01'")));
        assertEquals(List.of("8"), duckdb(reader, "SELECT count(*) FROM delta_scan('" + root.path()
                + "') WHERE dec > 219.00"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"cli", "python"})
    void testDuckDBReadsATableWithACheckpointWrittenHere(final String reader) {
        loaded(reader);
        final var root = at("checkpointed");
        for (var i = 0L; i < 12; i++) {
            ok(WRITER.write(LOCAL, root, ids(i * 2, i * 2 + 2)));
        }
        ok(mutations(LOCAL, root).delete(id(value -> value % 5 == 0), null));
        assertTrue(Files.exists(directory.resolve("checkpointed/_delta_log/" + Checkpoints.name(10))));
        final var expected = plain(read(root), "id", "name");
        assertEquals(19, expected.size());
        assertEquals(expected, scan(reader, root, "id, name"));
    }
}
