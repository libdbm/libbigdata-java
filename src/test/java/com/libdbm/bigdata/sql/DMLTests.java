package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * UPDATE, DELETE and INSERT through {@code scan.Mutations}, over in-memory tables a {@link TestFormat} holds: the
 * statements of the Delta, Iceberg and mount tests, checking what the engine decides (the rows, the calls, the
 * version and the messages) and leaving the file layouts, versions and deletion vectors to the {@code delta} and
 * {@code iceberg} modules; then the engine's own decisions on values, types and refusals.
 */
class DMLTests {

    static final Location LAKE = Location.parse("mem://lake").value();
    private static final List<String> WRITES = List.of("UPDATE 't' SET id = 2", "INSERT INTO 't' VALUES (3, 'x', 0)",
            "MERGE INTO 't' t USING 's' s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
            "CREATE VIEW v AS SELECT 1 AS x");
    private final List<SQLEngine> engines = new ArrayList<>();
    @TempDir
    Path directory;

    /**
     * A table of {@code id}, a text {@code name} and an integer {@code p}, one row per id.
     */
    static Table rows(final int... ids) {
        final var maps = new ArrayList<Map<String, Object>>();
        for (final var id : ids) {
            maps.add(Map.of("id", (long) id, "name", "n" + id, "p", (long) (id % 3)));
        }
        return ok(Table.rows("t", maps, new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.of("name", DataType.STRING, true), Field.of("p", DataType.INT64, false)))));
    }

    /**
     * Each row of {@code table} as {@code id name p}, sorted as text.
     */
    static List<String> lines(final Table table) {
        return table.rows().stream().map(row -> row.get("id") + " " + row.get("name") + " " + row.get("p")).sorted()
                .toList();
    }

    /**
     * Each row of {@code table} as {@code {name: value, ...}}, sorted as text.
     */
    static List<String> maps(final Table table) {
        return table.rows().stream().map(row -> {
            final var parts = new ArrayList<String>();
            row.forEach((name, value) -> parts.add(name + ": " + value));
            return "{" + String.join(", ", parts) + "}";
        }).sorted().toList();
    }

    /**
     * A writable engine over a memory mount whose tables are {@code tables}, by name under {@code mem://lake}.
     */
    static SQLEngine engine(final List<SQLEngine> engines, final Map<String, TestMutations> tables,
            final EngineOptions.Builder builder) {
        final var held = new HashMap<String, TestMutations>();
        tables.forEach((name, mutations) -> held.put(LAKE.child(name).value().toString(), mutations));
        final var engine = ok(SQLEngine.open(builder.mounts(List.of(new Mount(new MemoryStorage(), LAKE)))
                .formats(Formats.of(List.of(new TestFormat(held)))).build()));
        engines.add(engine);
        return engine;
    }

    /**
     * The one {@code version} of a DML result.
     */
    static long version(final Table result) {
        assertEquals(new Schema(List.of(Field.of("version", DataType.INT64, false))), result.schema());
        assertEquals(1, result.size());
        return (Long) result.column("version").value().orElseThrow().value(0);
    }

    /**
     * One row of each column type DML converts to.
     */
    private static Table typed() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.of("name", DataType.STRING, true), Field.decimal("d", 10, 2).withNullable(true),
                Field.of("f", DataType.FLOAT64, true), Field.of("b", DataType.BOOLEAN, true),
                Field.of("s", DataType.INT32, true)));
        final var first = new HashMap<String, Object>();
        first.put("id", 1L);
        first.put("name", "a");
        first.put("d", new Decimal(BigInteger.valueOf(150), 2));
        first.put("f", 1.5);
        first.put("b", true);
        first.put("s", 10L);
        final var second = new HashMap<String, Object>();
        second.put("id", 2L);
        second.put("name", "b");
        second.put("d", null);
        second.put("f", null);
        second.put("b", false);
        second.put("s", 20L);
        return ok(Table.rows("t", List.of(first, second), schema));
    }

    // Delta statements

    /**
     * The values of {@code column} of {@code table}, as text, in row order.
     */
    private static List<String> column(final Table table, final String column) {
        final var values = new ArrayList<String>();
        for (final var row : table.rows()) {
            values.add(String.valueOf(row.get(column)));
        }
        return values;
    }

    @AfterEach
    void teardown() {
        engines.forEach(SQLEngine::close);
    }

    private SQLEngine engine(final Map<String, TestMutations> tables) {
        return engine(engines, tables, EngineOptions.builder().readOnly(false));
    }

    @Test
    void testSQLSETRunsOnlyOnTheRowsWHERESelects() {
        final var t = new TestMutations(rows(1, 2, 3));
        final var engine = engine(Map.of("t", t));
        // On any row but id 1 the product overflows, which is an error.
        ok(engine.execute("UPDATE 't' SET p = id * 9223372036854775807 WHERE id = 1"));
        assertEquals(List.of("1 n1 9223372036854775807", "2 n2 2", "3 n3 0"), lines(t.table()));
    }

    /**
     * UPDATE of a column the table lacks is refused before anything is written, naming the column and the table, as
     * MERGE's SET is.
     */
    @Test
    void testUPDATEOfAMissingColumnSaysSo() {
        final var t = new TestMutations(rows(1, 2));
        final var engine = engine(Map.of("t", t));
        failsWith(engine.execute("UPDATE 't' SET c = 1"), Kind.INVALID,
                "UPDATE sets \"c\", which is not a column of t");
        assertEquals(List.of("1 n1 1", "2 n2 2"), lines(t.table()));
    }

    /**
     * A DOUBLE past the float32 range is refused by INSERT and UPDATE into a float32 column, nothing written, as
     * DuckDB refuses the CAST; a value within it is stored, and an infinity or NaN stays one.
     */
    @Test
    void testADOUBLEPastTheFloat32RangeIsRefused() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("f", DataType.FLOAT32,
                true)));
        final var t = new TestMutations(ok(Table.rows("t", List.of(Map.of("id", 1L, "f", 1.5)), schema)));
        final var engine = engine(Map.of("t", t));
        failsWith(engine.execute("INSERT INTO 't' VALUES (2, CAST(1e300 AS DOUBLE))"), Kind.INVALID,
                "CAST value 1e+300 is out of range for float32");
        failsWith(engine.execute("UPDATE 't' SET f = -1e300"), Kind.INVALID, "out of range for float32");
        assertEquals("[{id=1, f=1.5}]", t.table().rows().toString());
        ok(engine.execute("INSERT INTO 't' VALUES (2, 3.0e38), (3, CAST('Infinity' AS DOUBLE)), "
                + "(4, CAST('NaN' AS DOUBLE))"));
        final var stored = t.table().rows().stream().map(row -> String.valueOf(row.get("f"))).toList();
        assertEquals(List.of("1.5", String.valueOf((double) 3.0e38f), "Infinity", "NaN"), stored);
    }

    // Iceberg statements

    @Test
    void testBothStrategiesGiveTheSameRows() {
        // The statements' versions and rows, the same under either write strategy.
        final var t = new TestMutations(rows(IntStream.range(0, 12).toArray()));
        final var engine = engine(Map.of("t", t));
        final var versions = new ArrayList<Long>();
        for (final var statement : List.of(
                "UPDATE 't' SET name = CASE WHEN id > 5 THEN 'big' ELSE 'small' END WHERE p = 1",
                "UPDATE 't' SET name = UPPER(name) WHERE id % 2 = 0",
                "UPDATE 't' SET name = COALESCE(NULL, 'z'), p = p * 2 + id WHERE id BETWEEN 3 AND 7",
                "UPDATE 't' SET p = 0 WHERE id > 100",
                "UPDATE 't' SET p = 1 WHERE name = NULL",
                "UPDATE 't' SET p = p + 1")) {
            versions.add(version(ok(engine.execute(statement))));
        }
        assertEquals(List.of(1L, 2L, 3L, -1L, -1L, 4L), versions);
        assertEquals(List.of("0 N0 1", "1 small 2", "10 BIG 2", "11 n11 3", "2 N2 3", "3 z 4", "4 z 7", "5 z 10",
                "6 z 7", "7 z 10", "8 N8 3", "9 n9 1"), lines(t.table()));
    }

    @Test
    void testSQLFillsTheReadsFromWHERE() {
        final var t = new TestMutations(rows(IntStream.range(0, 30).toArray()));
        final var engine = engine(Map.of("t", t));
        ok(engine.execute("DELETE FROM 't' WHERE id >= 25 AND name <> 'x'"));
        final var reads = t.calls().getFirst().reads();
        assertEquals(Set.of("id", "name"), reads.columns());
        assertNotNull(reads.filter());
        assertEquals(lines(rows(IntStream.range(0, 25).toArray())), lines(t.table()));
    }

    @Test
    void testAPartitionOnlyDELETERemovesWholeFilesUnread() {
        // The engine's part is the reads it gives the writer.
        final var t = new TestMutations(rows(IntStream.range(0, 30).toArray()));
        final var engine = engine(Map.of("t", t));
        ok(engine.execute("DELETE FROM 't' WHERE p = 1"));
        final var reads = t.calls().getFirst().reads();
        assertEquals(Set.of("p"), reads.columns());
        assertNotNull(reads.filter());
        assertEquals(lines(rows(IntStream.range(0, 30).filter(i -> i % 3 != 1).toArray())), lines(t.table()));
        // Without a WHERE, every row goes, and the reads name no column.
        ok(engine.execute("DELETE FROM 't'"));
        assertEquals(Set.of(), t.calls().get(1).reads().columns());
        assertNull(t.calls().get(1).reads().filter());
        assertEquals(0, t.table().size());
    }

    @Test
    void testSQLUPDATEDELETEAndMERGEOnAnIcebergTable() {
        final var t = new TestMutations(rows(0, 1, 2, 3, 4, 5));
        final var engine = engine(Map.of("t", t, "source", new TestMutations(rows(4, 9))));
        ok(engine.execute("UPDATE 't' SET name = CONCAT('u', name) WHERE id < 2"));
        ok(engine.execute("DELETE FROM 't' WHERE id = 3"));
        ok(engine.execute("MERGE INTO 't' t USING 'source' s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"));
        ok(engine.execute("INSERT INTO 't' VALUES (20, 'v', 2)"));
        assertEquals(List.of("0 un0 0", "1 un1 1", "2 n2 2", "20 v 2", "4 n4 1", "5 n5 2", "9 n9 0"),
                lines(t.table()));
    }

    // Mounts

    @Test
    void testAReadTakesTheCatalogsCurrentMetadata() {
        // The engine's part is handing the format its context.
        final var backend = new Backend("catalog");
        final var tables = Map.of("t", new TestMutations(rows(0, 1)));
        final var engine = engine(engines, tables, EngineOptions.builder().context(Context.of(backend)));
        assertEquals(List.of("0 n0 0", "1 n1 1"), lines(ok(engine.execute("SELECT * FROM 't'"))));
        final var plain = engine(engines, tables, EngineOptions.builder());
        assertEquals(2, ok(plain.execute("SELECT * FROM 't'")).size());
    }

    @Test
    void testUPDATEDELETEMERGEAndINSERTCommitThroughIt() {
        final var backend = new Backend("catalog");
        final var t = new TestMutations(rows(0, 1, 2, 3));
        final var held = new HashMap<String, TestMutations>();
        held.put(LAKE.child("t").value().toString(), t);
        held.put(LAKE.child("source").value().toString(), new TestMutations(rows(3, 9)));
        final var format = new TestFormat(held);
        final var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false)
                .mounts(List.of(new Mount(new MemoryStorage(), LAKE))).formats(Formats.of(List.of(format)))
                .context(Context.of(backend)).build()));
        engines.add(engine);
        ok(engine.execute("UPDATE 't' SET name = CONCAT('u', name) WHERE id < 1"));
        ok(engine.execute("DELETE FROM 't' WHERE id = 2"));
        ok(engine.execute("MERGE INTO 't' t USING 'source' s ON t.id = s.id "
                + "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *"));
        ok(engine.execute("INSERT INTO 't' VALUES (20, 'v', 2)"));
        assertEquals(List.of("0 un0 0", "1 n1 1", "20 v 2", "9 n9 0"), lines(t.table()));
        assertEquals(4, t.version());
        // Every read and write reached the format with the backend.
        assertTrue(format.contexts().size() >= 5);
        assertTrue(
                format.contexts().stream().allMatch(context -> context.find(Backend.class).orElseThrow() == backend));
    }

    @Test
    void testMountedEnginesAreReadOnlyUnlessToldOtherwise() {
        final var t = new TestMutations(rows(1, 2));
        final var engine = engine(engines, Map.of("t", t), EngineOptions.builder());
        failsWith(engine.execute("UPDATE 't' SET id = 3"), Kind.DENIED);
        assertTrue(t.calls().isEmpty());
    }

    @Test
    void testADeltaTableInMemoryReadsAndUpdates() {
        final var t = new TestMutations(rows(4));
        final var engine = engine(Map.of("delta", t));
        assertEquals(1L,
                ok(engine.execute("SELECT COUNT(*) AS n FROM 'delta'")).column("n").value().orElseThrow().value(0));
        ok(engine.execute("UPDATE 'delta' SET id = 5"));
        assertEquals(5L, t.table().column("id").value().orElseThrow().value(0));
    }

    @Test
    void testIsReadOnlyByDefault() {
        final var t = new TestMutations(rows(1));
        final var engine = engine(engines, Map.of("t", t, "s", new TestMutations(rows(4))), EngineOptions.builder());
        for (final var statement : WRITES) {
            failsWith(engine.execute(statement), Kind.DENIED);
        }
        assertEquals(1L,
                ok(engine.execute("SELECT COUNT(*) AS n FROM 't'")).column("n").value().orElseThrow().value(0));
    }

    // The engine's decisions

    @Test
    void testWritesWhenOpenedWithReadOnlyFalse() {
        // The table has three columns, so the INSERT gives three values.
        final var t = new TestMutations(rows(1));
        final var engine = engine(Map.of("t", t, "s", new TestMutations(rows(4))));
        for (final var statement : WRITES) {
            ok(engine.execute(statement));
        }
        assertEquals(3L,
                ok(engine.execute("SELECT COUNT(*) AS n FROM 't'")).column("n").value().orElseThrow().value(0));
    }

    @Test
    void testEachStatementGivesItsVersionOrMinusOne() {
        final var t = new TestMutations(rows(1, 2, 3));
        final var engine = engine(Map.of("t", t));
        assertEquals(1, version(ok(engine.execute("UPDATE 't' SET name = 'x' WHERE id = 2"))));
        assertEquals(-1, version(ok(engine.execute("UPDATE 't' SET name = 'x' WHERE id = 99"))));
        assertEquals(-1, version(ok(engine.execute("DELETE FROM 't' WHERE id > 5"))));
        assertEquals(2, version(ok(engine.execute("DELETE FROM 't' WHERE id = 3"))));
        assertEquals(3, version(ok(engine.execute("INSERT INTO 't' (id, p) VALUES (4, 0)"))));
        assertEquals(List.of("1 n1 1", "2 x 2", "4 null 0"), lines(t.table()));
    }

    @Test
    void testAStreamGivesTheVersionTable() {
        final var t = new TestMutations(rows(1, 2));
        final var engine = engine(Map.of("t", t));
        try (var stream = engine.stream("DELETE FROM 't' WHERE id = 1")) {
            final var results = stream.toList();
            assertEquals(1, results.size());
            assertEquals(1, version(ok(results.getFirst())));
        }
        assertEquals(List.of("2 n2 2"), lines(t.table()));
    }

    @Test
    void testAReadOnlyEngineRefusesEachStatement() {
        final var engine = engine(engines, Map.of("t", new TestMutations(rows(1))), EngineOptions.builder());
        assertEquals("Access denied: UpdateStatement on a read-only engine",
                failsWith(engine.execute("UPDATE 't' SET name = 'x'"), Kind.DENIED).message());
        assertEquals("Access denied: DeleteStatement on a read-only engine",
                failsWith(engine.execute("DELETE FROM 't'"), Kind.DENIED).message());
        assertEquals("Access denied: InsertStatement on a read-only engine",
                failsWith(engine.execute("INSERT INTO 't' VALUES (1)"), Kind.DENIED).message());
        assertEquals("Access denied: MergeStatement on a read-only engine",
                failsWith(engine.execute("MERGE INTO 't' USING 'y' ON t.id = y.id WHEN MATCHED THEN DELETE"),
                        Kind.DENIED).message());
    }

    @Test
    void testATargetOutsideTheSandboxIsDenied() {
        final var t = new TestMutations(rows(1));
        final var engine = engine(Map.of("t", t));
        for (final var statement : List.of("UPDATE '../t' SET name = 'x'", "DELETE FROM 'mem://other/t'",
                "INSERT INTO '/etc/t' VALUES (1, 'x', 1)",
                "MERGE INTO 'mem://other/t' t USING 't' s ON t.id = s.id WHEN MATCHED THEN DELETE",
                "MERGE INTO 't' t USING '../s' s ON t.id = s.id WHEN MATCHED THEN DELETE")) {
            failsWith(engine.execute(statement), Kind.DENIED, "Access denied");
        }
        assertTrue(t.calls().isEmpty());
    }

    @Test
    void testATargetNoTableFormatHoldsFallsBackToDelta() throws IOException {
        // The default writer, Delta, reports that no table is there.
        final var file = Files.writeString(directory.resolve("x.csv"), "a,b\n1,2\n").toRealPath();
        final var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).mounts(List.of(new Mount(
                new LocalStorage(), Location.file(directory.toAbsolutePath().toString())))).build()));
        engines.add(engine);
        for (final var statement : List.of("UPDATE 'x.csv' SET a = 1", "DELETE FROM 'x.csv'",
                "INSERT INTO 'x.csv' VALUES (1, 2)", "MERGE INTO 'x.csv' t USING 'x.csv' s ON t.a = s.a "
                        + "WHEN MATCHED THEN DELETE")) {
            assertEquals("Not a Delta table (no _delta_log): " + Location.file(file.toString()),
                    failsWith(engine.execute(statement), Kind.MISSING).message());
        }
    }

    @Test
    void testADoubleQuotedTargetIsAPath() {
        final var t = new TestMutations(rows(1, 2));
        final var engine = engine(Map.of("t", t));
        ok(engine.execute("UPDATE \"t\" SET name = 'q' WHERE id = 2"));
        ok(engine.execute("DELETE FROM \"t\" WHERE id = 1"));
        ok(engine.execute("INSERT INTO \"t\" VALUES (3, 'r', 0)"));
        assertEquals(List.of("2 q 2", "3 r 0"), lines(t.table()));
    }

    @Test
    void testANonBooleanWHEREIsInvalid() {
        final var t = new TestMutations(rows(1, 2));
        final var engine = engine(Map.of("t", t));
        failsWith(engine.execute("UPDATE 't' SET name = 'x' WHERE id"), Kind.INVALID,
                "Non-boolean WHERE in UPDATE: int64");
        failsWith(engine.execute("UPDATE 't' SET name = 'x' WHERE name"), Kind.INVALID,
                "Non-boolean WHERE in UPDATE: string");
        failsWith(engine.execute("DELETE FROM 't' WHERE 1"), Kind.INVALID, "Non-boolean WHERE in DELETE: int32");
        assertTrue(t.calls().isEmpty());
    }

    @Test
    void testAWHEREThatIsNULLMatchesNoRow() {
        final var t = new TestMutations(rows(1, 2));
        final var engine = engine(Map.of("t", t));
        assertEquals(-1, version(ok(engine.execute("UPDATE 't' SET name = 'x' WHERE NULL"))));
        assertEquals(-1, version(ok(engine.execute("DELETE FROM 't' WHERE name = NULL"))));
        assertEquals(List.of("1 n1 1", "2 n2 2"), lines(t.table()));
    }

    @Test
    void testAWHEREOrSETThatCannotBeCompiledIsInvalid() {
        final var t = new TestMutations(rows(1, 2));
        final var engine = engine(Map.of("t", t));
        failsWith(engine.execute("UPDATE 't' SET name = 'x' WHERE nope = 1"), Kind.INVALID,
                "Unknown column: nope (for the string 'nope', use single quotes)");
        // An aggregate in a row expression is INVALID.
        failsWith(engine.execute("UPDATE 't' SET name = SUM(id)"), Kind.INVALID,
                "An aggregate function is not allowed in a row expression: SUM");
        // A subquery runs before the statement, so one that reads the target cannot run.
        failsWith(engine.execute("UPDATE 't' SET name = 'x' WHERE id IN (SELECT t.id)"), Kind.UNSUPPORTED,
                "A subquery in UPDATE runs before the statement, so it cannot read the target's columns");
        failsWith(engine.execute("DELETE FROM 't' WHERE EXISTS (SELECT t.id)"), Kind.UNSUPPORTED,
                "A subquery in DELETE runs before the statement, so it cannot read the target's columns");
        assertTrue(t.calls().isEmpty());
    }

    @Test
    void testAnOverflowInSETChangesNothing() {
        final var t = new TestMutations(rows(1, 2));
        final var engine = engine(Map.of("t", t));
        failsWith(engine.execute("UPDATE 't' SET id = id * 9223372036854775807"), Kind.INVALID,
                "integer overflow in \"expr\": 2 * 9223372036854775807 exceeds the signed 64-bit range");
        assertEquals(List.of("1 n1 1", "2 n2 2"), lines(t.table()));
        assertEquals(0, t.version());
    }

    // A SET value must have its column's type.
    @Test
    void testSETTakesAnIntegerColumnsTypeAndWidth() {
        final var t = new TestMutations(typed());
        final var engine = engine(Map.of("t", t));
        assertEquals("SET value of type decimal cannot be stored in column \"s\" of type int32; CAST it explicitly",
                failsWith(engine.execute("UPDATE 't' SET s = 2.5"), Kind.INVALID).message());
        ok(engine.execute("UPDATE 't' SET s = CAST(2.5 AS INTEGER)"));
        assertEquals(List.of("3", "3"), column(t.table(), "s"));
        ok(engine.execute("UPDATE 't' SET s = s + id WHERE b"));
        assertEquals(List.of("4", "3"), column(t.table(), "s"));
        assertEquals("SET value 3000000000 does not fit column \"s\" of type int32",
                failsWith(engine.execute("UPDATE 't' SET s = 3000000000"), Kind.INVALID).message());
        failsWith(engine.execute("UPDATE 't' SET s = 2.5e0"), Kind.INVALID,
                "SET value of type float64 cannot be stored in column \"s\" of type int32");
        failsWith(engine.execute("UPDATE 't' SET s = 'abc'"), Kind.INVALID,
                "SET value of type string cannot be stored in column \"s\" of type int32");
        failsWith(engine.execute("UPDATE 't' SET name = 5"), Kind.INVALID,
                "SET value of type int32 cannot be stored in column \"name\" of type string");
        assertEquals(List.of("4", "3"), column(t.table(), "s"));
    }

    @Test
    void testSETStoresAnExactDecimal() {
        final var t = new TestMutations(typed());
        final var engine = engine(Map.of("t", t));
        ok(engine.execute("UPDATE 't' SET d = 20"));
        assertEquals(List.of("20.00", "20.00"), column(t.table(), "d"));
        ok(engine.execute("UPDATE 't' SET d = 1.5 WHERE id = 1"));
        ok(engine.execute("UPDATE 't' SET d = d * 2"));
        assertEquals(List.of("3.00", "40.00"), column(t.table(), "d"));
        // Decimal division is a float, which a decimal column does not take.
        failsWith(engine.execute("UPDATE 't' SET d = d / 2"), Kind.INVALID, "SET value of type float64 cannot be "
                + "stored in column \"d\" of type decimal; CAST it explicitly");
        failsWith(engine.execute("UPDATE 't' SET d = f"), Kind.INVALID, "SET value of type float64 cannot be stored");
        failsWith(engine.execute("UPDATE 't' SET d = 1.234"), Kind.INVALID,
                "Column \"d\" has scale 2 but the value 1.234 needs 3 (storing it would drop digits)");
        assertEquals(List.of("3.00", "40.00"), column(t.table(), "d"));
    }

    @Test
    void testSETADecimalIntoAFloatColumnStoresItsValue() {
        final var t = new TestMutations(typed());
        final var engine = engine(Map.of("t", t));
        ok(engine.execute("UPDATE 't' SET f = d WHERE id = 1"));
        ok(engine.execute("UPDATE 't' SET f = 2.25 WHERE id = 2"));
        assertEquals(List.of("1.5", "2.25"), column(t.table(), "f"));
        ok(engine.execute("UPDATE 't' SET f = 1"));
        assertEquals(List.of("1.0", "1.0"), column(t.table(), "f"));
    }

    @Test
    void testSETNULLIntoANonNullableColumnIsInvalid() {
        final var t = new TestMutations(typed());
        final var engine = engine(Map.of("t", t));
        failsWith(engine.execute("UPDATE 't' SET id = NULL"), Kind.INVALID,
                "Column \"id\" is non-nullable but the value at index 0 is null");
        ok(engine.execute("UPDATE 't' SET name = NULL WHERE id = 1"));
        ok(engine.execute("UPDATE 't' SET b = NOT b"));
        assertEquals(List.of("null", "b"), column(t.table(), "name"));
        assertEquals(List.of("false", "true"), column(t.table(), "b"));
    }

    @Test
    void testSETAValueItsColumnCannotHoldIsInvalid() {
        // INVALID when planned.
        final var t = new TestMutations(typed());
        final var engine = engine(Map.of("t", t));
        failsWith(engine.execute("UPDATE 't' SET b = 1"), Kind.INVALID,
                "SET value of type int32 cannot be stored in column \"b\" of type boolean; CAST it explicitly");
        failsWith(engine.execute("UPDATE 't' SET f = 'x'"), Kind.INVALID,
                "SET value of type string cannot be stored in column \"f\" of type float64; CAST it explicitly");
        assertEquals(List.of("true", "false"), column(t.table(), "b"));
        assertEquals(0, t.version());
    }

    @Test
    void testINSERTAppendsRows() {
        final var t = new TestMutations(rows(1));
        final var engine = engine(Map.of("t", t));
        ok(engine.execute("INSERT INTO 't' VALUES (2, 'b', 2)"));
        ok(engine.execute("INSERT INTO 't' (id, name, p) VALUES (4, 'x', 1), (5, NULL, 2)"));
        ok(engine.execute("INSERT INTO 't' (p, id) VALUES (1 + 3, 9)"));
        assertEquals(List.of("1 n1 1", "2 b 2", "4 x 1", "5 null 2", "9 null 4"), lines(t.table()));
        assertEquals(List.of("insert", "insert", "insert"), t.calls().stream().map(TestMutations.Call::operation)
                .toList());
        assertEquals(2, t.calls().get(1).rows().size());
    }

    // INSERT

    @Test
    void testINSERTIntoALocationWithNoTableIsMissing() {
        final var t = new TestMutations(rows(1), "Delta", false);
        final var engine = engine(Map.of("t", t));
        assertEquals("INSERT target is not a Delta table: mem://lake/t (INSERT appends to an existing table; it "
                + "does not create one)",
                failsWith(engine.execute("INSERT INTO 't' VALUES (2, 'b', 2)"),
                        Kind.MISSING).message());
        assertTrue(t.calls().isEmpty());
    }

    @Test
    void testINSERTRefusesAColumnListThatDoesNotFit() {
        final var t = new TestMutations(rows(1));
        final var engine = engine(Map.of("t", t));
        assertEquals("INSERT names column \"nope\", which is not a column of mem://lake/t (id, name, p)",
                failsWith(engine.execute("INSERT INTO 't' (id, nope) VALUES (4, 4)"), Kind.SCHEMA).message());
        assertEquals("INSERT names a column more than once: [id, id]",
                failsWith(engine.execute("INSERT INTO 't' (id, id) VALUES (4, 4)"), Kind.SCHEMA).message());
        assertEquals("INSERT supplies 1 value(s) for 2 column(s)",
                failsWith(engine.execute("INSERT INTO 't' (id, name) VALUES (4)"), Kind.SCHEMA).message());
        assertEquals("INSERT supplies 2 value(s) for 3 column(s)",
                failsWith(engine.execute("INSERT INTO 't' VALUES (4, 'x')"), Kind.SCHEMA).message());
        assertTrue(t.calls().isEmpty());
    }

    @Test
    void testINSERTANullIntoANonNullableColumnIsASchemaError() {
        final var t = new TestMutations(rows(1));
        final var engine = engine(Map.of("t", t));
        assertEquals("INSERT into mem://lake/t: Column \"id\" is non-nullable but the value at index 0 is null",
                failsWith(engine.execute("INSERT INTO 't' (name) VALUES ('x')"), Kind.SCHEMA).message());
        assertTrue(t.calls().isEmpty());
    }

    @Test
    void testINSERTWidensAValueToItsColumn() {
        final var t = new TestMutations(typed());
        final var engine = engine(Map.of("t", t));
        ok(engine.execute("INSERT INTO 't' (id, d, f, s) VALUES (3, 7, 7, -5)"));
        ok(engine.execute("INSERT INTO 't' (id, f, name, b) VALUES (4, 1e3, CAST(5 AS VARCHAR), 1 = 1)"));
        ok(engine.execute("INSERT INTO 't' (id, name) VALUES (1 + 4, UPPER('q'))"));
        final var rows = t.table().slice(2);
        assertEquals(List.of("7.00", "null", "null"), column(rows, "d"));
        assertEquals(List.of("7.0", "1000.0", "null"), column(rows, "f"));
        assertEquals(List.of("-5", "null", "null"), column(rows, "s"));
        assertEquals(List.of("null", "5", "Q"), column(rows, "name"));
        assertEquals(List.of("null", "true", "null"), column(rows, "b"));
    }

    @Test
    void testINSERTRefusesAValueItsColumnCannotStore() {
        final var t = new TestMutations(typed());
        final var engine = engine(Map.of("t", t));
        assertEquals("INSERT value 3000000000 (int64) cannot be stored in column \"s\" of type int32",
                failsWith(engine.execute("INSERT INTO 't' (id, s) VALUES (4, 3000000000)"), Kind.SCHEMA).message());
        assertEquals("INSERT value x (string) cannot be stored in column \"s\" of type int32",
                failsWith(engine.execute("INSERT INTO 't' (id, s) VALUES (4, 'x')"), Kind.SCHEMA).message());
        assertEquals("INSERT value 5 (int8) cannot be stored in column \"name\" of type string",
                failsWith(engine.execute("INSERT INTO 't' (id, name) VALUES (4, 5)"), Kind.SCHEMA).message());
        assertEquals("INSERT value 1 (int8) cannot be stored in column \"b\" of type boolean",
                failsWith(engine.execute("INSERT INTO 't' (id, b) VALUES (4, 1)"), Kind.SCHEMA).message());
        failsWith(engine.execute("INSERT INTO 't' (id, name) VALUES (9223372036854775807 + 1, 'x')"), Kind.INVALID,
                "integer overflow in \"expr\": 9223372036854775807 + 1 exceeds the signed 64-bit range");
        assertTrue(t.calls().isEmpty());
    }

    @Test
    void testINSERTOfAColumnIsInvalid() {
        // A VALUES row cannot read a column, so the column is unknown.
        final var t = new TestMutations(typed());
        final var engine = engine(Map.of("t", t));
        failsWith(engine.execute("INSERT INTO 't' (id, name) VALUES (4, name)"), Kind.INVALID, "name");
        assertTrue(t.calls().isEmpty());
    }

    @Test
    void testINSERTADecimalAtTheColumnsScale() {
        // At the column's scale, so 1.5 is 1.50.
        final var t = new TestMutations(typed());
        final var engine = engine(Map.of("t", t));
        ok(engine.execute("INSERT INTO 't' (id, d) VALUES (3, 1.5), (4, -1.5), (5, 0.25)"));
        assertEquals(List.of("1.50", "-1.50", "0.25"), column(t.table().slice(2), "d"));
        assertEquals("INSERT into mem://lake/t: Column \"d\" has scale 2 but the value 1.234 needs 3 (storing it "
                + "would drop digits)",
                failsWith(engine.execute("INSERT INTO 't' (id, d) VALUES (6, 1.234)"),
                        Kind.SCHEMA).message());
    }

    @Test
    void testINSERTADecimalIntoAFloatColumnStoresItsValue() {
        final var t = new TestMutations(typed());
        final var engine = engine(Map.of("t", t));
        ok(engine.execute("INSERT INTO 't' VALUES (4, 'd', 1.25, 2.5, true, 7)"));
        assertEquals(List.of("{id: 4, name: d, d: 1.25, f: 2.5, b: true, s: 7}"), maps(t.table().slice(2)));
        // A decimal is refused where a number is not stored as one, its value named at its scale.
        assertEquals("INSERT value 2.5 (decimal) cannot be stored in column \"s\" of type int32",
                failsWith(engine.execute("INSERT INTO 't' (id, s) VALUES (5, 2.5)"), Kind.SCHEMA).message());
    }

    @Test
    void testINSERTADateIntoADateColumn() {
        // A DATE value is stored in a date column; an integer column refuses it.
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.of("d", DataType.DATE, true), Field.of("ts", DataType.TIMESTAMP, true)));
        final var t = new TestMutations(Table.empty("t", schema));
        final var engine = engine(Map.of("t", t));
        ok(engine.execute("INSERT INTO 't' VALUES (1, DATE '2024-01-02', TIMESTAMP '2024-01-02 03:04:05')"));
        assertEquals(Instant.parse("2024-01-02T00:00:00Z"), t.table().column("d").value().orElseThrow().value(0));
        assertEquals(Instant.parse("2024-01-02T03:04:05Z"), t.table().column("ts").value().orElseThrow().value(0));
        assertEquals("INSERT value 2024-01-02T00:00:00Z (timestamp) cannot be stored in column \"id\" of type int64",
                failsWith(engine.execute("INSERT INTO 't' (id) VALUES (DATE '2024-01-02')"), Kind.SCHEMA)
                        .message());
        assertEquals(1, t.table().size());
    }

    /**
     * A stand-in for an Iceberg catalog backend: a value the engine passes to the format untouched.
     */
    private record Backend(String name) {
    }
}
