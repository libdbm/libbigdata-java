package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.delta.DeltaMutations;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.iceberg.Tables;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.DeltaSQLTests.LOCAL;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * INSERT ... SELECT, UPDATE ... FROM, subqueries in DML, MERGE {@code WHEN MATCHED AND} and
 * {@code INSERT (columns) VALUES}, and DML on a registered table; then the engine's checks of a registered table.
 */
class DMLFormsTests {

    private SQLEngine engine;

    /**
     * The committed version a DML statement answers.
     */
    private static long version(final Table result) {
        return (Long) result.column("version").value().orElseThrow().value(0);
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()));
        ok(engine.register("s", ok(Table.rows("s", List.of(Map.of("key", 2L, "label", "a"),
                Map.of("key", 5L, "label", "b"), Map.of("key", 20L, "label", "c")),
                new Schema(List.of(
                        Field.of("key", DataType.INT64, true), Field.of("label", DataType.STRING, true)))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * Each format and strategy: a table of ids partitioned by {@code p} at a path, and its rows
     * read back.
     */
    @Nested
    class EachFormat {

        @TempDir
        Path directory;

        /**
         * A table of {@code values} partitioned by {@code p} in {@code format} at {@code path}.
         */
        private void create(final String format, final Path path, final int... values) {
            final var root = Location.file(path.toString());
            if (format.startsWith("Delta")) {
                final var vectors = format.endsWith("deletion vectors");
                final var all = vectors ? IntStream.concat(IntStream.of(values), IntStream.of(99)).toArray() : values;
                ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build()).write(LOCAL, root,
                        DMLTests.rows(all)));
                if (vectors) {
                    // The first deletion vector adds the table feature.
                    ok(new DeltaMutations(LOCAL, root, DeltaOptions.defaults()).delete(rows -> BoolColumn.of("where",
                            rows.column(rows.schema().index("id")).values().stream().map(id -> (Long) id == 99L)
                                    .toList()),
                            null));
                }
                return;
            }
            ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("p")).build()).write(LOCAL, root,
                    DMLTests.rows(values)));
            final var mode = format.endsWith("copy-on-write") ? "copy-on-write" : "merge-on-read";
            Tables.properties(path, Map.of("write.merge.mode", mode, "write.update.mode", mode, "write.delete.mode",
                    mode));
        }

        /**
         * The rows of the table at {@code path} as {@code id name p}, sorted.
         */
        private List<String> lines(final String format, final Path path) {
            final var root = Location.file(path.toString());
            return DMLTests.lines(format.startsWith("Delta")
                    ? ok(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, root, ScanOptions.defaults()))
                    : ok(new IcebergReader(IcebergOptions.defaults()).read(LOCAL, root, ScanOptions.defaults())));
        }

        @ParameterizedTest
        @ValueSource(strings = {"Delta, rewriting files", "Delta, with deletion vectors", "Iceberg, copy-on-write",
                "Iceberg, merge-on-read"})
        void testINSERTSELECTWithAColumnListAndAWITH(final String format) {
            final var path = directory.resolve("t");
            create(format, path, 1, 2, 3);
            ok(engine.execute("INSERT INTO '" + path + "' SELECT key, label, key % 3 FROM s WHERE key > 2"));
            ok(engine.execute("INSERT INTO '" + path + "' (id, p) WITH w AS (SELECT 40 AS k) SELECT k, 1 FROM w"));
            assertEquals(List.of("1 n1 1", "2 n2 2", "20 c 2", "3 n3 0", "40 null 1", "5 b 2"), lines(format, path));
        }

        @ParameterizedTest
        @ValueSource(strings = {"Delta, rewriting files", "Delta, with deletion vectors", "Iceberg, copy-on-write",
                "Iceberg, merge-on-read"})
        void testSubqueriesInUPDATEDELETEAndINSERT(final String format) {
            final var path = directory.resolve("t");
            create(format, path, 1, 2, 3);
            ok(engine.execute("UPDATE '" + path + "' SET name = (SELECT MAX(label) FROM s) "
                    + "WHERE id IN (SELECT key FROM s)"));
            ok(engine.execute("DELETE FROM '" + path + "' WHERE id = (SELECT MIN(key) FROM s) - 1 "
                    + "AND EXISTS (SELECT 1 FROM s)"));
            ok(engine.execute("INSERT INTO '" + path + "' VALUES ((SELECT COUNT(*) FROM s), 'k', 0)"));
            assertEquals(List.of("2 c 2", "3 k 0", "3 n3 0"), lines(format, path));
        }

        @ParameterizedTest
        @ValueSource(strings = {"Delta, rewriting files", "Delta, with deletion vectors", "Iceberg, copy-on-write",
                "Iceberg, merge-on-read"})
        void testUPDATEFROMTheRestOfItsWHEREACondition(final String format) {
            final var path = directory.resolve("t");
            create(format, path, 1, 2, 3);
            ok(engine.execute("UPDATE '" + path + "' SET name = s.label FROM s WHERE s.key = id AND s.label <> 'zz'"));
            assertEquals(List.of("1 n1 1", "2 a 2", "3 n3 0"), lines(format, path));
        }

        @ParameterizedTest
        @ValueSource(strings = {"Delta, rewriting files", "Delta, with deletion vectors", "Iceberg, copy-on-write",
                "Iceberg, merge-on-read"})
        void testMERGEWHENMATCHEDANDAndINSERTColumnsVALUES(final String format) {
            final var path = directory.resolve("t");
            create(format, path, 1, 2, 3);
            ok(engine.execute("MERGE INTO '" + path + "' t USING s ON t.id = s.key "
                    + "WHEN MATCHED AND t.id > 1 THEN UPDATE SET name = s.label "
                    + "WHEN NOT MATCHED THEN INSERT (id, name, p) VALUES (s.key, s.label || '!', 0)"));
            assertEquals(List.of("1 n1 1", "2 a 2", "20 c! 0", "3 n3 0", "5 b! 0"), lines(format, path));
        }

        @ParameterizedTest
        @ValueSource(strings = {"Delta, rewriting files", "Delta, with deletion vectors", "Iceberg, copy-on-write",
                "Iceberg, merge-on-read"})
        void testAMatchedRowTheConditionDoesNotHoldForIsLeftAndNotInserted(final String format) {
            final var path = directory.resolve("t");
            create(format, path, 1, 2, 3);
            ok(engine.execute("MERGE INTO '" + path + "' t USING s ON t.id = s.key WHEN MATCHED AND t.id > 2 "
                    + "THEN DELETE WHEN NOT MATCHED THEN INSERT (id, name, p) VALUES (s.key, 'x', 0)"));
            assertEquals(List.of("1 n1 1", "2 n2 2", "20 x 0", "3 n3 0", "5 x 0"), lines(format, path));
        }
    }

    /**
     * DML on a registered table.
     */
    @Nested
    class ARegisteredTable {

        @BeforeEach
        void setup() {
            ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("id", 1L, "name", "a", "age", 30L),
                    Map.of("id", 2L, "name", "b", "age", 40L)),
                    new Schema(List.of(Field.of("id", DataType.INT64,
                            true), Field.of("name", DataType.STRING, true), Field.of("age", DataType.INT64, true)))))));
        }

        /**
         * The rows of t as {@code id name age}, by id.
         */
        private List<String> read() {
            final var out = new ArrayList<String>();
            for (final var row : ok(engine.execute("SELECT * FROM t ORDER BY id")).rows()) {
                out.add(row.get("id") + " " + row.get("name") + " " + row.get("age"));
            }
            return out;
        }

        @Test
        void testTakesINSERTUPDATEDELETEAndMERGE() {
            ok(engine.execute("INSERT INTO t (id) VALUES (3)"));
            ok(engine.execute("UPDATE t SET age = age + 1 WHERE id = 1"));
            ok(engine.execute("DELETE FROM t WHERE id = 2"));
            ok(engine.execute("MERGE INTO t USING (SELECT 3 AS id, 99 AS age) s ON t.id = s.id "
                    + "WHEN MATCHED THEN UPDATE SET age = s.age"));
            assertEquals(List.of("1 a 31", "3 null 99"), read());
        }

        @Test
        void testADataFrameAViewOrAnUnknownNameFailsPlainly() {
            ok(engine.register("f", DataFrame.of(ok(Table.rows("f", List.of(Map.of("x", 1L)))))));
            failsWith(engine.execute("DELETE FROM f"), Kind.UNSUPPORTED, "DataFrame");
            failsWith(engine.execute("UPDATE nowhere SET x = 1"), Kind.MISSING, "nowhere");
        }

        @Test
        void testACorrelatedSubqueryInDMLFailsPlainly() {
            failsWith(engine.execute("UPDATE t SET age = (SELECT MAX(key) FROM s WHERE s.key > t.age)"),
                    Kind.UNSUPPORTED, "runs before the statement");
        }

        // The engine's checks and their messages.

        @Test
        void testEachFormOfANameThatIsNoTableFails() {
            ok(engine.register("f", DataFrame.of(ok(Table.rows("f", List.of(Map.of("x", 1L)))))));
            ok(engine.execute("CREATE VIEW v AS SELECT 1 AS x"));
            final var frame = "f is a registered DataFrame, which DML does not change; register a table "
                    + "(registerTable or CREATE TABLE AS) instead";
            for (final var sql : List.of("INSERT INTO f VALUES (1)", "UPDATE f SET x = 1", "DELETE FROM f",
                    "MERGE INTO f USING s ON f.x = s.key WHEN MATCHED THEN DELETE")) {
                assertEquals(frame, failsWith(engine.execute(sql), Kind.UNSUPPORTED).message(), sql);
            }
            for (final var sql : List.of("INSERT INTO v VALUES (1)", "UPDATE v SET x = 1", "DELETE FROM v",
                    "MERGE INTO v USING s ON v.x = s.key WHEN MATCHED THEN DELETE")) {
                assertEquals("v is a view, which DML does not change",
                        failsWith(engine.execute(sql), Kind.UNSUPPORTED).message(), sql);
            }
            for (final var sql : List.of("INSERT INTO nowhere VALUES (1)", "UPDATE nowhere SET x = 1",
                    "DELETE FROM nowhere", "MERGE INTO nowhere USING s ON nowhere.x = s.key WHEN MATCHED THEN "
                            + "DELETE")) {
                assertEquals("Table not found: nowhere", failsWith(engine.execute(sql), Kind.MISSING).message(),
                        sql);
            }
        }

        @Test
        void testANameMatchesInAnyCase() {
            ok(engine.execute("DELETE FROM T WHERE id = 2"));
            assertEquals(List.of("1 a 30"), read());
        }

        @Test
        void testEveryColumnBecomesNullable() {
            // A table registered with columns that hold no NULL takes one once DML changes it.
            ok(engine.register("n", ok(Table.rows("n", List.of(Map.of("id", 1L, "name", "a")), new Schema(List.of(
                    Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING, false)))))));
            ok(engine.execute("UPDATE n SET name = NULL WHERE id = 1"));
            assertTrue(ok(engine.schema("n")).fields().stream().allMatch(Field::nullable));
            assertEquals(Arrays.asList(1L, null), ok(engine.execute("SELECT id, name FROM n")).rows().stream()
                    .flatMap(row -> Stream.of(row.get("id"), row.get("name"))).toList());
        }

        @Test
        void testAStatementThatChangesNothingKeepsTheTable() {
            final var before = ok(engine.execute("SELECT * FROM t"));
            assertEquals(-1L, version(ok(engine.execute("DELETE FROM t WHERE id = 9"))));
            assertEquals(-1L, version(ok(engine.execute("UPDATE t SET age = 0 WHERE id = 9"))));
            assertEquals(0L, version(ok(engine.execute("UPDATE t SET age = 0 WHERE id = 1"))));
            assertEquals(before.schema(), ok(engine.execute("SELECT * FROM t WHERE id = 2")).schema());
        }

        @Test
        void testAFailingINSERTLeavesTheTableAsItWas() {
            failsWith(engine.execute("INSERT INTO t (id) VALUES (3), ('x')"), Kind.SCHEMA,
                    "INSERT value x (");
            assertEquals(List.of("1 a 30", "2 b 40"), read());
        }

        @Test
        void testAFailingUPDATELeavesTheTableAsItWas() {
            // The first row's value is computed, the second's fails: nothing is registered.
            failsWith(engine.execute("UPDATE t SET age = age + CAST(1 / (id - 2) AS BIGINT)"), Kind.INVALID,
                    "division by zero");
            assertEquals(List.of("1 a 30", "2 b 40"), read());
        }

        @Test
        void testAFailingDELETELeavesTheTableAsItWas() {
            failsWith(engine.execute("DELETE FROM t WHERE 1 / (id - 2) = 1"), Kind.INVALID, "division by zero");
            assertEquals(List.of("1 a 30", "2 b 40"), read());
        }

        @Test
        void testAFailingMERGELeavesTheTableAsItWas() {
            // Two source rows match id 1: a cardinality violation, after id 2 has been matched.
            failsWith(engine.execute("MERGE INTO t USING (SELECT 2 AS id UNION ALL SELECT 1 UNION ALL SELECT 1) s "
                    + "ON t.id = s.id WHEN MATCHED THEN UPDATE SET age = 0"), Kind.INVALID,
                    "Table MERGE cardinality violation");
            assertEquals(List.of("1 a 30", "2 b 40"), read());
        }

        @Test
        void testAMERGESourcePastTheCapsIsLIMIT() {
            try (var capped = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).maxMaterializedRows(2L)
                    .build()))) {
                ok(capped.register("t", ok(Table.rows("t", List.of(Map.of("id", 1L))))));
                ok(capped.register("s", ok(Table.rows("s", List.of(Map.of("id", 1L), Map.of("id", 2L),
                        Map.of("id", 3L))))));
                failsWith(capped.execute("MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *"),
                        Kind.LIMIT);
                assertEquals(1, ok(capped.execute("SELECT * FROM t")).size());
            }
        }

        @Test
        void testAReadOnlyEngineRefusesEach() {
            try (var reading = ok(SQLEngine.open(EngineOptions.defaults()))) {
                ok(reading.register("t", ok(Table.rows("t", List.of(Map.of("id", 1L))))));
                for (final var sql : List.of("INSERT INTO t VALUES (2)", "UPDATE t SET id = 2", "DELETE FROM t",
                        "MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE")) {
                    failsWith(reading.execute(sql), Kind.DENIED, "on a read-only engine");
                }
                assertEquals(1, ok(reading.execute("SELECT * FROM t")).size());
            }
        }

        @Test
        void testINSERTSELECTTakesTheRowsByPositionOrByTheColumnList() {
            ok(engine.execute("INSERT INTO t SELECT key, label, key * 10 FROM s WHERE key < 10"));
            ok(engine.execute("INSERT INTO t (age, id) SELECT 7, key FROM s WHERE key = 20"));
            ok(engine.execute("INSERT INTO t (id, name) (SELECT 9, 'z')"));
            final var out = new ArrayList<String>();
            for (final var row : ok(engine.execute("SELECT * FROM t ORDER BY id, name")).rows()) {
                out.add(row.get("id") + " " + row.get("name") + " " + row.get("age"));
            }
            assertEquals(List.of("1 a 30", "2 a 20", "2 b 40", "5 b 50", "9 z null", "20 null 7"), out);
            // No row is no change, and a query over the target reads it as it was.
            assertEquals(-1L, version(ok(engine.execute("INSERT INTO t (id) SELECT key FROM s WHERE key > 100"))));
            ok(engine.execute("INSERT INTO t SELECT * FROM t"));
            assertEquals(12, ok(engine.execute("SELECT * FROM t")).size());
        }

        @Test
        void testINSERTSELECTRefusesWhatTheTargetCannotTake() {
            for (final var entry : List.of(
                    List.of("INSERT INTO t SELECT key, label FROM s", "INSERT supplies 2 column(s) for 3"),
                    List.of("INSERT INTO t (id) SELECT label FROM s",
                            "INSERT value a (string) cannot be stored in column \"id\" of type int64"),
                    List.of("INSERT INTO t (id) SELECT 1.5",
                            "INSERT value 1.5 (decimal) cannot be stored in column \"id\" of type int64"),
                    List.of("INSERT INTO t (nope) SELECT 1",
                            "INSERT names column \"nope\", which is not a column of t (id, name, age)"),
                    List.of("INSERT INTO t (id, id) SELECT 1, 2", "INSERT names a column more than once: [id, id]"))) {
                assertEquals(entry.get(1), failsWith(engine.execute(entry.getFirst()), Kind.SCHEMA).message(),
                        entry.getFirst());
            }
            assertEquals(List.of("1 a 30", "2 b 40"), read());
        }

        @Test
        void testASubqueryRunsOnceBeforeTheWriteReadingTheTargetAsItWas() {
            ok(engine.execute("UPDATE t SET age = (SELECT MAX(age) FROM t) + id"));
            assertEquals(List.of("1 a 41", "2 b 42"), read());
            ok(engine.execute("DELETE FROM t WHERE id IN (SELECT id FROM t WHERE age > 41)"));
            assertEquals(List.of("1 a 41"), read());
            ok(engine.execute("INSERT INTO t VALUES ((SELECT COUNT(*) FROM t) + 1, (SELECT MIN(label) FROM s), 1)"));
            assertEquals(List.of("1 a 41", "2 a 1"), read());
            ok(engine.execute("MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id "
                    + "WHEN MATCHED THEN UPDATE SET age = (SELECT MAX(key) FROM s)"));
            assertEquals(List.of("1 a 20", "2 a 1"), read());
        }

        @Test
        void testASubqueryWithNoRowIsNULLOrFALSE() {
            ok(engine.execute("UPDATE t SET name = (SELECT label FROM s WHERE key > 100) WHERE id = 1"));
            assertEquals(List.of("1 null 30", "2 b 40"), read());
            // x NOT IN () is TRUE and NOT EXISTS of no row TRUE: every row goes.
            ok(engine.execute("DELETE FROM t WHERE id NOT IN (SELECT key FROM s WHERE key > 100) AND NOT EXISTS "
                    + "(SELECT 1 FROM s WHERE key > 100)"));
            assertEquals(List.of(), read());
        }

        @Test
        void testASubqueryInDMLIsRefused() {
            for (final var entry : List.of(
                    List.of("UPDATE t SET age = (SELECT key FROM s)", "invalid",
                            "A scalar subquery in UPDATE returned more than one row"),
                    List.of("UPDATE t SET age = (SELECT key, label FROM s WHERE key = 2)", "invalid",
                            "A subquery in UPDATE returns one column, not 2"),
                    List.of("DELETE FROM t WHERE id = ANY (SELECT key FROM s)", "unsupported",
                            "An ANY or ALL subquery is not supported in DELETE"),
                    List.of("UPDATE t SET age = (SELECT MAX(x) FROM nowhere)", "unsupported", "A subquery in UPDATE "
                            + "runs before the statement, so it cannot read the target's columns: Table not found: "
                            + "nowhere"),
                    List.of("DELETE FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.key = t.id)", "unsupported",
                            "A subquery in DELETE runs before the statement, so it cannot read the target's columns: "
                                    + "Unknown column: t.id"),
                    List.of("UPDATE t SET age = (SELECT CAST(2.50 AS DECIMAL(5,2)))", "invalid",
                            "SET value of type decimal cannot be stored in column \"age\" of type int64; CAST it "
                                    + "explicitly"))) {
                final var error = Results.err(engine.execute(entry.getFirst()));
                assertEquals(Kind.valueOf(entry.get(1).toUpperCase(Locale.ROOT)), error.kind(), entry.getFirst());
                assertEquals(entry.get(2), error.message(), entry.getFirst());
            }
            assertEquals(List.of("1 a 30", "2 b 40"), read());
        }

        @Test
        void testUPDATEFROMIsAMERGEOnItsKeyEqualities() {
            // An unqualified target column is the target's; the rest of the WHERE, a subquery included, a condition.
            ok(engine.execute("UPDATE t SET name = s.label FROM s WHERE s.key = id"));
            assertEquals(List.of("1 a 30", "2 a 40"), read());
            ok(engine.execute("UPDATE t x SET name = 'y' FROM s WHERE s.key = x.id AND x.age > 45"));
            assertEquals(List.of("1 a 30", "2 a 40"), read());
            ok(engine.execute("UPDATE t SET name = u.label FROM (SELECT 2 AS key, 'q' AS label) u WHERE u.key = t.id "
                    + "AND (SELECT COUNT(*) FROM s) = 3"));
            assertEquals(List.of("1 a 30", "2 q 40"), read());
            ok(engine.execute("UPDATE t SET name = label FROM s WHERE id = s.key"));
            assertEquals(List.of("1 a 30", "2 a 40"), read());
            assertEquals(-1L, version(ok(engine.execute("UPDATE t SET name = s.label FROM s WHERE id = s.key "
                    + "AND s.label = 'zz'"))));
        }

        @Test
        void testMERGEWHENMATCHEDANDAndINSERTVALUES() {
            // A matched row the condition does not hold for is left, and its source row not inserted.
            ok(engine.execute("MERGE INTO t USING s ON t.id = s.key WHEN MATCHED AND t.age > 45 THEN DELETE "
                    + "WHEN NOT MATCHED BY TARGET THEN INSERT (id) VALUES (s.key)"));
            assertEquals(List.of("1 a 30", "2 b 40", "5 null null", "20 null null"), read());
            ok(engine.execute("MERGE INTO t USING s ON t.id = s.key WHEN MATCHED AND t.id IN (SELECT key FROM s) "
                    + "AND t.id < 10 THEN UPDATE SET age = 0"));
            assertEquals(List.of("1 a 30", "2 b 0", "5 null 0", "20 null null"), read());
            ok(engine.execute("MERGE INTO t USING (SELECT 7 AS key, 'g' AS label) s ON t.id = s.key "
                    + "WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.label, (SELECT MAX(key) FROM s))"));
            assertEquals(List.of("1 a 30", "2 b 0", "5 null 0", "7 g 20", "20 null null"), read());
        }

        @Test
        void testUPDATEFROMAndTheMERGEFormsAreRefused() {
            final var violation = "Table MERGE cardinality violation: multiple source rows match the target row "
                    + "with join key 2; dedupe the source before merging";
            for (final var entry : List.of(
                    List.of("UPDATE t SET name = s.label FROM s, t WHERE s.key = id", "unsupported",
                            "UPDATE ... FROM reads one table; join the sources in a subquery"),
                    List.of("UPDATE t SET name = s.label FROM s JOIN s AS r ON s.key = r.key WHERE s.key = id",
                            "unsupported", "UPDATE ... FROM reads a table, a file or a subquery"),
                    List.of("UPDATE t SET name = s.label FROM s WHERE s.key > id", "unsupported",
                            "UPDATE ... FROM needs a WHERE equality between a column of the target and a column of s"),
                    List.of("UPDATE t SET name = 'q' FROM (SELECT 2 AS key) WHERE key = id", "unsupported",
                            "UPDATE ... FROM needs a WHERE equality between a column of the target and a column of "
                                    + "unnamed_subquery"),
                    List.of("UPDATE t SET name = s.label FROM (SELECT 2 AS key, 'q' AS label UNION ALL SELECT 2, 'r') "
                            + "s WHERE s.key = id", "invalid", violation),
                    List.of("UPDATE t SET name = t.name FROM t WHERE t.id = id", "invalid",
                            "MERGE target and source are both named t; alias one to tell their columns apart"),
                    List.of("UPDATE nowhere SET x = s.label FROM s WHERE s.key = x", "missing",
                            "Table not found: nowhere"),
                    List.of("UPDATE t SET name = s.label FROM s WHERE s.key = id AND s.label", "invalid",
                            "A MERGE WHEN MATCHED AND condition must be boolean, not string"),
                    List.of("MERGE INTO t USING s ON t.id = s.key WHEN MATCHED AND 1 THEN DELETE", "invalid",
                            "A MERGE WHEN MATCHED AND condition must be boolean, not int32"),
                    List.of("MERGE INTO t USING (SELECT 2 AS key UNION ALL SELECT 2) s ON t.id = s.key "
                            + "WHEN MATCHED AND t.id > 5 THEN DELETE", "invalid", violation),
                    List.of("MERGE INTO t USING s ON t.id = s.key WHEN NOT MATCHED THEN INSERT (id) VALUES (s.key, 1)",
                            "invalid", "MERGE INSERT gives 2 value(s) for 1 column(s)"),
                    List.of("MERGE INTO t USING s ON t.id = s.key WHEN NOT MATCHED THEN INSERT VALUES (s.key)",
                            "invalid", "MERGE INSERT gives 1 value(s) for 3 column(s)"),
                    List.of("MERGE INTO t USING s ON t.id = s.key WHEN NOT MATCHED THEN INSERT (id, id) "
                            + "VALUES (s.key, 1)", "invalid", "MERGE INSERT names column \"id\" twice"),
                    List.of("MERGE INTO t USING s ON t.id = s.key WHEN NOT MATCHED THEN INSERT (id, zz) "
                            + "VALUES (s.key, 1)", "invalid", "MERGE inserts column \"zz\", which the target lacks"),
                    List.of("MERGE INTO t USING s ON t.id = s.key WHEN NOT MATCHED THEN INSERT (id, name) "
                            + "VALUES (s.key, 5)", "invalid",
                            "SET value of type int32 cannot be stored in column "
                                    + "\"name\" of type string; CAST it explicitly"),
                    List.of("MERGE INTO t USING s ON t.id = s.key WHEN NOT MATCHED THEN INSERT (id, name) "
                            + "VALUES (t.id, 'x')", "invalid", "Unknown column: t.id"),
                    List.of("MERGE INTO t USING s ON t.id = s.key WHEN MATCHED THEN DELETE WHEN MATCHED THEN DELETE",
                            "invalid", "SQL Parse Error: MERGE takes at most one WHEN MATCHED and one WHEN NOT "
                                    + "MATCHED clause"),
                    List.of("MERGE INTO t USING s ON t.id = s.key WHEN NOT MATCHED THEN INSERT * "
                            + "WHEN NOT MATCHED THEN INSERT *", "invalid",
                            "SQL Parse Error: MERGE takes at most one "
                                    + "WHEN MATCHED and one WHEN NOT MATCHED clause"))) {
                final var error = Results.err(engine.execute(entry.getFirst()));
                assertEquals(Kind.valueOf(entry.get(1).toUpperCase(Locale.ROOT)), error.kind(), entry.getFirst());
                assertEquals(entry.get(2), error.message(), entry.getFirst());
            }
            assertEquals(List.of("1 a 30", "2 b 40"), read());
        }

        @Test
        void testAnUnknownColumnInDMLIsReportedBeforeItsType() {
            for (final var entry : List.of(
                    List.of("UPDATE t SET name = zz", "Unknown column: zz (for the string 'zz', use single quotes)"),
                    List.of("UPDATE t SET id = t.zz", "Unknown column: t.zz"),
                    List.of("UPDATE t SET name = 'x' WHERE t.zz = 1", "Unknown column: t.zz"),
                    List.of("DELETE FROM t WHERE zz", "Unknown column: zz (for the string 'zz', use single quotes)"),
                    List.of("MERGE INTO t USING s ON t.id = s.key WHEN MATCHED THEN UPDATE SET name = q.id",
                            "Unknown column: q.id"))) {
                assertEquals(entry.get(1), failsWith(engine.execute(entry.getFirst()), Kind.INVALID).message(),
                        entry.getFirst());
            }
        }

        @Test
        void testAQuotedTargetIsAPathInEitherQuoteStyle() {
            // 't' and "t" name files, not the registered table: neither exists in the working directory.
            for (final var sql : List.of("DELETE FROM 't'", "DELETE FROM \"t\"")) {
                assertFalse(engine.execute(sql).ok(), sql);
            }
            assertEquals(List.of("1 a 30", "2 b 40"), read());
        }
    }
}
