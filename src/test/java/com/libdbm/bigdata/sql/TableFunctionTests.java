package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Relation;
import com.libdbm.bigdata.sql.parser.SQLParser;
import com.libdbm.bigdata.sql.parser.Statement;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Table functions in {@code FROM}: one grammar, any name followed by {@code (}, and one table of the names the engine
 * reads. Ported from Dart 4.0.0's {@code table_function_test.dart}.
 */
class TableFunctionTests {

    private static final LocalStorage LOCAL = new LocalStorage();
    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64, false),
            Field.of("v", DataType.STRING, false)));

    @TempDir
    Path directory;
    private SQLEngine engine;

    @BeforeEach
    void setup() throws IOException {
        parquet("root/p/a.parquet", 1, "x");
        parquet("root/p/b.parquet", 2, "y");
        parquet("root/a.dat", 3, "z");
        parquet("out/a.parquet", 9, "q");
        write("root/p/note.txt", "not parquet");
        parquet("root/mixed/a.parquet", 4, "w");
        write("root/mixed/b.csv", "id,v\n5,c\n");
        put("root/d/k=1/a.parquet", Map.of("id", 1L, "v", "a"));
        put("root/d/k=2/b.parquet", Map.of("id", 2L, "v", "b", "w", 2.5));
        put("root/d/k=2/sub/c.parquet", Map.of("id", 3L, "v", "c"));
        put("root/n/a.parquet", Map.of("id", 1L, "filename", "own"));
        write("root/c/a.csv", "id,v\n1,x\n");
        write("root/c/b.csv", "id,v\n2,y\n");
        write("root/j/a.json", "{\"id\": 1, \"v\": \"x\"}\n");
        write("root/j/b.jsonl", "{\"id\": 2, \"v\": \"y\"}\n");
        write("root/j/c.txt", "not json");
        avro("root/avro/a.avro", 1L, "x");
        avro("root/avro/b.avro", 2L, "y");
        write("root/avro/note.txt", "not avro");
        avro("root/hive/k=1/a.avro", 1L, "x");
        avro("root/hive/k=2/b.avro", 2L, "y");
        avro("root/wide/b.avro", 2L, "y");
        avro("out/a.avro", 9L, "z");
        write("root/bad.parquet", "not parquet");
        arrow("root/arrow/a.arrow", 1L, "x", false);
        arrow("root/arrow/b.arrows", 2L, "y", true);
        arrow("root/arrow/c.ipc", 3L, "z", true);
        write("root/arrow/note.txt", "not arrow");
        arrow("root/harrow/k=1/a.feather", 1L, "x", false);
        arrow("root/harrow/k=2/b.feather", 2L, "y", false);
        arrow("out/a.arrow", 9L, "q", false);
        engine = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(LOCAL,
                Location.file(directory.resolve("root").toAbsolutePath().toString())))).build()));
    }

    private void write(final String name, final String text) throws IOException {
        final var path = directory.resolve(name);
        Files.createDirectories(path.getParent());
        Files.writeString(path, text);
    }

    private void parquet(final String name, final long id, final String v) throws IOException {
        final var path = directory.resolve(name);
        Files.createDirectories(path.getParent());
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path.toAbsolutePath().toString()),
                ok(Table.rows("t", List.of(Map.of("id", id, "v", v)), SCHEMA))));
    }

    private void put(final String name, final Map<String, Object> row) throws IOException {
        final var path = directory.resolve(name);
        Files.createDirectories(path.getParent());
        final var fields = new ArrayList<Field>();
        for (final var key : List.of("id", "v", "w", "filename")) {
            if (row.containsKey(key)) {
                fields.add(Field.of(key, switch (row.get(key)) {
                    case Long _ -> DataType.INT64;
                    case Double _ -> DataType.FLOAT64;
                    default -> DataType.STRING;
                }, false));
            }
        }
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path.toAbsolutePath().toString()),
                ok(Table.rows("t", List.of(row), new Schema(fields)))));
    }

    private void avro(final String name, final long id, final String v) throws IOException {
        final var path = directory.resolve(name);
        Files.createDirectories(path.getParent());
        ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, Location.file(path.toAbsolutePath().toString()),
                ok(Table.rows("t", List.of(Map.of("id", id, "v", v)), SCHEMA))));
    }

    private void arrow(final String name, final long id, final String v, final boolean stream) throws IOException {
        final var path = directory.resolve(name);
        Files.createDirectories(path.getParent());
        ok(new ArrowWriter(ArrowOptions.builder().stream(stream).build()).write(LOCAL, Location.file(path
                .toAbsolutePath().toString()), ok(Table.rows("t", List.of(Map.of("id", id, "v", v)), SCHEMA))));
    }

    private static List<String> shape(final Schema schema) {
        return schema.fields().stream().map(field -> field.name() + " " + field.type() + " " + field.nullable())
                .toList();
    }

    private List<List<Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> (List<Object>) new ArrayList<>(row.values()))
                .toList();
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private static Relation.Call from(final String sql) {
        final var select = (Statement.Select) ok(new SQLParser().parse(sql));
        return assertInstanceOf(Relation.Call.class, select.from().getFirst());
    }

    @Test
    void testAnyNameFollowedByAParenthesisIsACall() {
        final var call = from("SELECT * FROM foo(1, x := 2) AS f(a)");
        assertEquals("foo", call.name());
        assertEquals(List.of(new Expression.Literal(1L)), call.arguments());
        assertEquals(List.of("x"), List.copyOf(call.options().keySet()));
        assertEquals(new Expression.Literal(2L), call.options().get("x"));
        assertEquals("f", call.alias());
        assertEquals(List.of("a"), call.columns());
    }

    @Test
    void testASeriesCallParses() {
        final var call = from("SELECT * FROM range(3)");
        assertEquals("range", call.name());
        assertEquals(1, call.arguments().size());
        assertTrue(call.options().isEmpty());
        assertEquals(null, call.alias());
    }

    @Test
    void testAnOptionIsNamedWithEqualsOrColonEquals() {
        final var call = from("SELECT * FROM READ_PARQUET('a.parquet', Union_By_Name = true, filename := 1 + 1, "
                + "null = 'x')");
        assertEquals("read_parquet", call.name());
        assertEquals(List.of("union_by_name", "filename", "null"), List.copyOf(call.options().keySet()));
        assertInstanceOf(Expression.Binary.class, call.options().get("filename"));
    }

    @Test
    void testTwoCallsWrittenAlikeShareOneKey() {
        final var call = "SELECT * FROM read_parquet(['a', 'b'], filename = true)";
        assertEquals(from(call).key(), from(call).key());
        assertEquals(from(call).key(), from("SELECT * FROM read_parquet(['a', 'b'], filename = TRUE)").key());
        assertEquals(from(call).key(), from("SELECT * FROM read_parquet( [ 'a','b' ] ,FILENAME=true)").key());
        assertNotEquals(from(call).key(), from("SELECT * FROM read_parquet(['a'])").key());
        // A value that is not a literal is keyed by its text.
        final var negative = "SELECT * FROM range(5, 0, 0 - 2)";
        assertEquals(from(negative).key(), from(negative).key());
        assertNotEquals(from(negative).key(), from("SELECT * FROM range(5, 0, 0 - 3)").key());
        // No quoted path starts as a key does.
        assertTrue(from(call).key().startsWith("\u0001"));
    }

    @Test
    void testAKeywordBeforeAParenthesisIsNoCall() {
        assertInstanceOf(Relation.Values.class,
                ((Statement.Select) ok(new SQLParser().parse("SELECT * FROM VALUES (1)"))).from()
                        .getFirst());
    }

    @Test
    void testAnUnknownNameIsInvalid() {
        failsWith(engine.execute("SELECT * FROM foo(1, x := 2) AS f(a)"), Kind.INVALID,
                "Unknown table function foo; the table functions are generate_series, range, read_arrow, read_avro, read_csv, "
                        + "read_csv_auto, read_json, read_json_auto, read_parquet");
        failsWith(engine.execute("SELECT * FROM (SELECT 1) s JOIN Foo() ON true"), Kind.INVALID,
                "Unknown table function foo; the table functions are generate_series, range, read_arrow, read_avro, read_csv, "
                        + "read_csv_auto, read_json, read_json_auto, read_parquet");
    }

    @Test
    void testAPathFoldedFromAnExpressionIsRead() {
        assertEquals(List.of(List.of(1L)), rows("SELECT count(*) FROM read_parquet('p/' || 'a.parquet')"));
    }

    @Test
    void testAPathThatDoesNotFoldIsInvalid() {
        failsWith(engine.execute("SELECT * FROM read_parquet(x)"), Kind.INVALID, "read_parquet: takes a constant path");
        failsWith(engine.execute("SELECT * FROM read_parquet(1)"), Kind.INVALID,
                "read_parquet: takes a path, or a list of paths");
        failsWith(engine.execute("SELECT * FROM read_parquet()"), Kind.INVALID,
                "read_parquet: takes one path, or a list of paths, before its options");
    }

    @Test
    void testAValueThatDoesNotFoldIsInvalid() {
        final var result = engine.execute("SELECT * FROM read_parquet('p/a.parquet', filename = x)");
        assertTrue(!result.ok() && result.error().kind() == Kind.INVALID, String.valueOf(result));
    }

    @Test
    void testAnUnknownOptionIsInvalid() {
        failsWith(engine.execute("SELECT * FROM read_parquet('p/a.parquet', nope = 1)"), Kind.INVALID,
                "read_parquet: no option nope; it takes hive_partitioning, union_by_name and filename");
        failsWith(engine.execute("SELECT * FROM read_parquet('p/a.parquet', compression = 'snappy')"),
                Kind.UNSUPPORTED, "read_parquet does not take the option compression; it takes hive_partitioning, "
                        + "union_by_name and filename");
    }

    @Test
    void testReadParquetByPathGlobAndDirectory() {
        assertEquals(List.of(List.of(1L, "x")), rows("SELECT * FROM read_parquet('p/a.parquet')"));
        for (final var from : List.of("read_parquet('p/*.parquet')", "read_parquet('p')", "READ_PARQUET('p') AS q")) {
            assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT * FROM " + from + " ORDER BY id"),
                    from);
        }
        // A directory lists the function's files only.
        assertEquals(List.of(List.of(4L, "w")), rows("SELECT * FROM read_parquet('mixed')"));
        // Read as Parquet whatever its extension, and under the function's name or the alias.
        assertEquals(List.of(List.of(3L)), rows("SELECT read_parquet.id FROM read_parquet('a.dat')"));
        assertEquals(List.of(List.of(3L, 1L)), rows("SELECT q.id, r.id FROM read_parquet('a.dat') q, "
                + "read_parquet('p/a.parquet') r"));
    }

    @Test
    void testAFileThatIsNotParquetIsCorrupt() {
        final var result = engine.execute("SELECT * FROM read_parquet('bad.parquet')");
        assertTrue(!result.ok() && result.error().kind() == Kind.CORRUPT
                && result.error().message().contains("bad.parquet"), String.valueOf(result));
        final var missing = engine.execute("SELECT * FROM read_parquet('none/*.parquet')");
        assertTrue(!missing.ok() && missing.error().kind() == Kind.MISSING, String.valueOf(missing));
    }

    @Test
    void testAPathOutsideTheRootIsRefused() {
        final var outside = directory.resolve("out/a.parquet").toAbsolutePath().toString();
        for (final var path : List.of("../out/a.parquet", outside, "p/../../out/a.parquet")) {
            final var result = engine.execute("SELECT * FROM read_parquet('" + path + "')");
            assertTrue(!result.ok() && result.error().kind() == Kind.DENIED, path + ": " + result);
        }
    }

    @Test
    void testAReadCallPlansAsAQuotedPathDoes() {
        // The same pruning filter, projection and COUNT(*) from footers; only the qualifier differs.
        for (final var query : List.of("SELECT id FROM %s WHERE k = 2", "SELECT count(*) FROM %s")) {
            final var call = physical("EXPLAIN " + query.formatted("read_parquet('d')")).stream()
                    .map(step -> step.replace("read_parquet.", "d.")).toList();
            final var path = physical("EXPLAIN " + query.formatted("'d'"));
            assertEquals(path, call, query);
        }
        assertTrue(physical("EXPLAIN SELECT count(*) FROM read_parquet('d')").stream()
                .anyMatch(step -> step.contains("from metadata")));
        assertTrue(physical("EXPLAIN SELECT id FROM read_parquet('d') WHERE k = 2").stream()
                .anyMatch(step -> step.contains("FileScan") && step.contains("[id, k] filter k = 2")));
    }

    private List<String> physical(final String sql) {
        return rows(sql).stream().filter(row -> row.getFirst().equals("physical")).map(row -> String.valueOf(row
                .getLast())).toList();
    }

    @Test
    void testReadCsvByPathListGlobAndDirectory() {
        assertEquals(List.of(List.of(1L, "x")), rows("SELECT * FROM read_csv('c/a.csv')"));
        // A list is read in its order.
        assertEquals(List.of(List.of(2L, "y"), List.of(1L, "x")), rows("SELECT * FROM read_csv(['c/b.csv', "
                + "'c/a.csv'])"));
        for (final var from : List.of("read_csv('c/*.csv')", "read_csv('c')", "read_csv_auto('c')")) {
            assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT * FROM " + from + " ORDER BY id"),
                    from);
        }
    }

    @Test
    void testTheDatasetOptions() {
        final var both = List.of(Arrays.asList(1L, "a", null, 1L), Arrays.<Object>asList(2L, "b", 2.5, 2L));
        assertEquals(both, rows("SELECT * FROM read_parquet('d/*/*.parquet', hive_partitioning = true) ORDER BY id"));
        assertEquals(both, rows("SELECT * FROM read_parquet('d/*/*.parquet', union_by_name = true) ORDER BY id"));
        assertEquals(both, rows("SELECT * FROM read_parquet('d/*/*.parquet', union_by_name = false) ORDER BY id"));
        assertEquals(List.of(Arrays.asList(1L, "a", null), Arrays.<Object>asList(2L, "b", 2.5)), rows(
                "SELECT * FROM read_parquet('d/*/*.parquet', hive_partitioning = false) ORDER BY id"));
        assertEquals(List.of(Arrays.asList(1L, "a", null, "d/k=1/a.parquet", 1L), Arrays.<Object>asList(2L, "b",
                2.5, "d/k=2/b.parquet", 2L), Arrays.asList(3L, "c", null, "d/k=2/sub/c.parquet", 2L)), rows(
                        "SELECT id, v, w, filename, k FROM read_parquet('d', filename = true) ORDER BY id"));
        assertEquals(List.of(List.of(2L, "d/k=2/b.parquet")), rows("SELECT id, f FROM read_parquet('d/*/*.parquet', "
                + "filename = 'f') WHERE f = 'd/k=2/b.parquet'"));
        // A file named on its own keeps the keys of its directories.
        assertEquals(List.of(List.of(1L, 1L), List.of(2L, 2L)), rows("SELECT id, k FROM read_parquet(["
                + "'d/k=1/a.parquet', 'd/k=2/*.parquet']) ORDER BY id"));
        failsWith(engine.execute("SELECT * FROM read_parquet('n/*.parquet', filename = true)"), Kind.INVALID,
                "Option filename adds the column \"filename\"");
        failsWith(engine.execute("SELECT * FROM read_parquet('d', filename = 'k')"), Kind.INVALID,
                "Option filename adds the column \"k\", but a partition key");
        failsWith(engine.execute("SELECT * FROM read_parquet('d', union_by_name = 'x')"), Kind.INVALID,
                "read_parquet: union_by_name takes a BOOLEAN");
        failsWith(engine.execute("SELECT * FROM read_parquet('d', filename = '')"), Kind.INVALID,
                "read_parquet: filename takes a column name");
    }

    @Test
    void testADeltaTableIsRefused() {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(directory.resolve("root/lake")
                .toAbsolutePath().toString()), ok(Table.rows("t", List.of(Map.of("id", 1L, "v", "x")), SCHEMA))));
        for (final var path : List.of("lake", "lake/*.parquet", "['p/a.parquet', 'lake']")) {
            final var from = path.startsWith("[") ? path : "'" + path + "'";
            final var result = engine.execute("SELECT * FROM read_parquet(" + from + ")");
            assertTrue(!result.ok() && result.error().kind() == Kind.UNSUPPORTED && result.error().message()
                    .contains(" the table "), path + ": " + result);
        }
    }

    @Test
    void testThePathsOfOneCallNameOneStorage() throws IOException {
        final var other = directory.resolve("out").toAbsolutePath().toString();
        try (var two = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(LOCAL, Location.file(
                directory.resolve("root").toAbsolutePath().toString())), new Mount(new LocalStorage(),
                        Location.file(
                                other))))
                .build()))) {
            final var inside = directory.resolve("root/p/a.parquet").toAbsolutePath();
            assertEquals(List.of(List.of(9L)), ok(two.execute("SELECT id FROM read_parquet('" + other
                    + "/a.parquet')")).rows().stream().map(row -> List.copyOf(row.values())).toList());
            failsWith(two.execute("SELECT * FROM read_parquet(['" + inside + "', '" + other + "/a.parquet'])"),
                    Kind.UNSUPPORTED, "read_parquet reads the files of one storage; its paths name more");
        }
    }

    @Test
    void testReadJsonByPathGlobAndDirectory() {
        assertEquals(List.of(List.of(1L, "x")), rows("SELECT * FROM read_json('j/a.json')"));
        for (final var from : List.of("read_json('j/*')", "read_json('j')", "read_json_auto('j')",
                "read_json(['j/a.json', 'j/b.jsonl'])")) {
            assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT * FROM " + from + " ORDER BY id"),
                    from);
        }
    }

    @Test
    void testReadAvroByPathListGlobAndDirectory() {
        assertEquals(List.of(List.of(1L, "x")), rows("SELECT * FROM read_avro('avro/a.avro')"));
        // A directory lists its .avro files, not note.txt.
        for (final var from : List.of("read_avro(['avro/a.avro', 'avro/b.avro'])", "read_avro('avro/*.avro')",
                "read_avro('avro')")) {
            assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT * FROM " + from + " ORDER BY id"),
                    from);
        }
    }

    @Test
    void testReadAvroTakesTheDatasetOptions() throws IOException {
        ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, Location.file(directory.resolve("root/wide/a.avro")
                .toAbsolutePath().toString()), ok(
                        Table.rows("t", List.of(Map.of("id", 1L)), new Schema(List.of(
                                SCHEMA.fields().getFirst()))))));
        assertEquals(List.of("id", "v", "k"), ok(engine.execute("SELECT * FROM read_avro('hive/*/*.avro') "
                + "ORDER BY id")).schema().names());
        assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT * FROM read_avro('hive/*/*.avro', "
                + "hive_partitioning = false) ORDER BY id"));
        assertEquals(List.of(Arrays.asList(1L, null), List.of(2L, "y")), rows("SELECT * FROM read_avro('wide/*.avro', "
                + "union_by_name = true) ORDER BY id"));
        assertEquals(List.of(List.of(1L, "avro/a.avro"), List.of(2L, "avro/b.avro")), rows("SELECT id, filename FROM "
                + "read_avro('avro/*.avro', filename = true) ORDER BY id"));
    }

    @Test
    void testReadAvroReadsTimestampsAsGiven() throws IOException {
        final var path = directory.resolve("root/stamps.avro");
        final var at = Instant.parse("2020-01-01T10:00:00Z");
        ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, Location.file(path.toAbsolutePath().toString()), ok(
                Table.rows("t", List.of(Map.of("l", at)), new Schema(List.of(Field.of("l", DataType.TIMESTAMP,
                        false)))))));
        // The two conventions differ only in a zone mark this engine's TIMESTAMP does not carry.
        for (final var from : List.of("read_avro('stamps.avro')", "read_avro('stamps.avro', timestamps = 'spec')",
                "read_avro('stamps.avro', timestamps = 'duckdb')", "read_avro('stamps.avro', timestamps = 'DuckDB')",
                "'stamps.avro'")) {
            assertEquals(List.of(List.of(at)), rows("SELECT l FROM " + from), from);
        }
    }

    @Test
    void testReadAvroRefusesAnUnknownOptionOrValue() {
        failsWith(engine.execute("SELECT * FROM read_avro('avro/a.avro', timestamps = 'utc')"), Kind.INVALID,
                "read_avro: timestamps takes 'spec' or 'duckdb', not utc");
        failsWith(engine.execute("SELECT * FROM read_avro('avro/a.avro', timestamps = 1)"), Kind.INVALID,
                "read_avro: timestamps takes 'spec' or 'duckdb', not 1");
        failsWith(engine.execute("SELECT * FROM read_avro('avro/a.avro', bogus = 1)"), Kind.INVALID,
                "read_avro: no option bogus; it takes hive_partitioning, union_by_name, filename, timestamps");
        failsWith(engine.execute("SELECT * FROM read_avro('hive/*/*.avro', hive_types_autocast = 0)"),
                Kind.UNSUPPORTED, "read_avro does not take the option hive_types_autocast");
    }

    @Test
    void testReadAvroRefusesAPathOutsideTheRoot() {
        final var outside = directory.resolve("out").toAbsolutePath().toString();
        for (final var path : List.of("../out/a.avro", outside + "/a.avro", "avro/../../out/a.avro",
                "../out/*.avro")) {
            final var result = engine.execute("SELECT * FROM read_avro('" + path + "')");
            assertTrue(!result.ok() && result.error().kind() == Kind.DENIED, path + ": " + result);
        }
    }

    @Test
    void testReadArrowReadsWhatAPathReads() {
        // The file form, the stream form, and ipc holding a stream.
        for (final var file : List.of("arrow/a.arrow", "arrow/b.arrows", "arrow/c.ipc")) {
            final var read = ok(engine.execute("SELECT * FROM read_arrow('" + file + "')"));
            final var path = ok(engine.execute("SELECT * FROM '" + file + "'"));
            // Only the qualifier differs, as for read_parquet.
            assertEquals(shape(path.schema()), shape(read.schema()), file);
            assertEquals(path.rows(), read.rows(), file);
            assertEquals(1, read.size(), file);
        }
    }

    @Test
    void testReadArrowTakesAGlobADirectoryAndAList() {
        // A directory and a glob list the Arrow files, not note.txt.
        for (final var from : List.of("read_arrow(['arrow/a.arrow', 'arrow/b.arrows', 'arrow/c.ipc'])",
                "read_arrow('arrow/*')", "read_arrow('arrow')")) {
            assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y"), List.of(3L, "z")), rows("SELECT * FROM " + from
                    + " ORDER BY id"), from);
        }
        assertEquals(List.of(List.of(2L, "y"), List.of(1L, "x")), rows("SELECT * FROM read_arrow(['arrow/b.arrows', "
                + "'arrow/a.arrow'])"));
    }

    @Test
    void testReadArrowTakesTheDatasetParameters() {
        assertEquals(List.of("id", "v", "k"), ok(engine.execute("SELECT * FROM read_arrow('harrow/*/*.feather')"))
                .schema().names());
        assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT * FROM read_arrow("
                + "'harrow/*/*.feather', hive_partitioning = false, union_by_name = true) ORDER BY id"));
        assertEquals(List.of(List.of(1L, "arrow/a.arrow")), rows("SELECT id, filename FROM "
                + "read_arrow('arrow/a.arrow', filename = true)"));
    }

    @Test
    void testReadArrowRefusesAnyOtherParameter() {
        for (final var option : List.of("header", "compression", "timestamps")) {
            failsWith(engine.execute("SELECT * FROM read_arrow('arrow/a.arrow', " + option + " = true)"), Kind.INVALID,
                    "read_arrow: no option " + option + "; it takes hive_partitioning, union_by_name and filename");
        }
        for (final var path : List.of("../out/a.arrow", "../out/*.arrow")) {
            final var result = engine.execute("SELECT * FROM read_arrow('" + path + "')");
            assertTrue(!result.ok() && result.error().kind() == Kind.DENIED, path + ": " + result);
        }
    }
}
