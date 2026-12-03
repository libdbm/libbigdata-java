package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * SQL UPDATE and DELETE on Delta tables, through the engine and the {@code delta} format's mutations: UPDATE SET
 * shares the SELECT evaluator's semantics, DML fails closed with no silent degrade, and DML follows three-valued
 * logic.
 */
@Timeout(60)
class DeltaSQLTests {

    static final LocalStorage LOCAL = new LocalStorage();

    static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    @TempDir
    Path directory;

    private SQLEngine engine;

    private String table;

    /**
     * An engine that writes, with paths outside its sandbox allowed.
     */
    static SQLEngine writable() {
        return ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()));
    }

    /**
     * A table of {@code fields} holding {@code rows}, each the values of the fields in order.
     */
    static Table table(final List<Field> fields, final Object[]... rows) {
        final var schema = new Schema(fields);
        final var maps = new ArrayList<Map<String, Object>>();
        for (final var row : rows) {
            final var map = new HashMap<String, Object>();
            for (var i = 0; i < fields.size(); i++) {
                map.put(fields.get(i).name(), row[i]);
            }
            maps.add(map);
        }
        return ok(Table.rows("t", maps, schema));
    }

    /**
     * One row of values.
     */
    static Object[] row(final Object... values) {
        return values;
    }

    /**
     * Writes {@code rows} as a new Delta table at {@code path}.
     */
    static void write(final String path, final Table rows) {
        ok(WRITER.write(LOCAL, Location.file(path), rows));
    }

    /**
     * The Delta table at {@code path}, read whole.
     */
    static Table read(final String path) {
        return ok(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, Location.file(path), ScanOptions.defaults()));
    }

    /**
     * The one {@code version} of a DML result.
     */
    static long version(final Table result) {
        return DMLTests.version(result);
    }

    /**
     * A table of a non-nullable int64 {@code id} and a non-nullable string {@code name} n&lt;id&gt;.
     */
    private static Table t(final long... ids) {
        final var rows = Arrays.stream(ids).mapToObj(id -> row(id, "n" + id)).toArray(Object[][]::new);
        return table(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING, false)), rows);
    }

    /**
     * The values of {@code column} of the Delta table at {@code path}, by id.
     */
    static Map<Long, Object> by(final String path, final String column) {
        final var values = new TreeMap<Long, Object>();
        for (final var row : read(path).rows()) {
            values.put((Long) row.get("id"), row.get(column));
        }
        return values;
    }

    @BeforeEach
    void setup() {
        engine = writable();
        table = directory.resolve("tbl").toString();
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The names of the table, by id.
     */
    private Map<Long, Object> names() {
        return by(table, "name");
    }

    @Nested
    class SQLDML {

        @Test
        void testSQLUPDATESETWHEREOnADeltaTable() {
            write(table, t(0, 1, 2, 3, 4));
            final var result = ok(engine.execute("UPDATE '" + table + "' SET name = 'X' WHERE id >= 3"));
            assertEquals(1, version(result));
            assertEquals(Map.of(0L, "n0", 1L, "n1", 2L, "n2", 3L, "X", 4L, "X"), names());
        }

        @Test
        void testSQLDELETEWHEREOnADeltaTable() {
            write(table, t(0, 1, 2, 3, 4));
            final var result = ok(engine.execute("DELETE FROM '" + table + "' WHERE id >= 3 OR name = 'n0'"));
            assertEquals(1, version(result));
            assertEquals(Map.of(1L, "n1", 2L, "n2"), names());
            // A WHERE that is NULL for every row matches none: no commit.
            final var none = ok(engine.execute("DELETE FROM '" + table + "' WHERE name = NULL"));
            assertEquals(-1, version(none));
            // Without a WHERE, every row goes.
            ok(engine.execute("DELETE FROM '" + table + "'"));
            assertEquals(Map.of(), names());
        }

        @Test
        void testSQLDELETEWithABadWHEREIsInvalid() {
            write(table, t(0, 1));
            for (final var where : List.of("id + 1", "missing = 1")) {
                failsWith(engine.execute("DELETE FROM '" + table + "' WHERE " + where), Kind.INVALID);
            }
            assertEquals(Map.of(0L, "n0", 1L, "n1"), names());
        }

        @Test
        void testSQLUPDATESETWithACASEExpression() {
            write(table, t(1, 2, 3));
            ok(engine.execute("UPDATE '" + table + "' SET name = CASE WHEN id >= 3 THEN 'hi' ELSE name END"));
            assertEquals(Map.of(1L, "n1", 2L, "n2", 3L, "hi"), names());
        }

        @Test
        void testSQLUPDATESETWithAScalarFunction() {
            write(table, t(1, 2));
            ok(engine.execute("UPDATE '" + table + "' SET name = UPPER(name) WHERE id = 1"));
            assertEquals(Map.of(1L, "N1", 2L, "n2"), names());
        }

        @Test
        void testSQLUPDATESETCOALESCEFillsANULL() {
            write(table, table(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING)),
                    row(1L, "a"), row(2L, null)));
            ok(engine.execute("UPDATE '" + table + "' SET name = COALESCE(name, 'X')"));
            assertEquals(Map.of(1L, "a", 2L, "X"), names());
        }

        @Test
        void testSQLUPDATEWithAnArithmeticSETExpression() {
            write(table, table(List.of(Field.of("id", DataType.INT64, false), Field.of("v", DataType.INT64, false)),
                    row(1L, 10L), row(2L, 20L), row(3L, 30L)));
            ok(engine.execute("UPDATE '" + table + "' SET v = v + 100 WHERE id = 2"));
            assertEquals(Map.of(1L, 10L, 2L, 120L, 3L, 30L), by(table, "v"));
        }

        @Test
        void testArithmeticOnANonNumericColumnFailsLoudFormatException() {
            // A mistyped operand yields a domain error, not a raw TypeError.
            write(table, t(1, 2));
            failsWith(engine.execute("UPDATE '" + table + "' SET name = name + 1 WHERE id = 1"), Kind.INVALID);
            assertEquals(Map.of(1L, "n1", 2L, "n2"), names());
        }

        @Nested
        class SQLUPDATESETSharesSELECTEvaluatorSemantics {

            @Test
            void testANDWithANULLOperandKeepsNULLNotFalse3VL() {
                write(table, table(List.of(Field.of("id", DataType.INT64, false), Field.of("flag", DataType.BOOLEAN),
                        Field.of("out", DataType.BOOLEAN)), row(1L, null, null)));
                ok(engine.execute("UPDATE '" + table + "' SET out = flag AND TRUE"));
                // NULL AND TRUE = NULL, not false.
                assertNull(read(table).rows().getFirst().get("out"));
            }

            @Test
            void testInt64OverflowInASETExpressionFailsLoudNotWrapped() {
                write(table, table(List.of(Field.of("v", DataType.INT64, false)), row(1L)));
                failsWith(engine.execute("UPDATE '" + table + "' SET v = 9223372036854775807 + 1"), Kind.INVALID);
                assertEquals(1L, read(table).rows().getFirst().get("v"));
            }

            @Test
            void testDivideByZeroInASETExpressionFailsAndCommitsNothing() {
                write(table, table(List.of(Field.of("id", DataType.INT64, false), Field.of("x", DataType.FLOAT64)),
                        row(1L, 1.0)));
                // Division by zero is an error, so the UPDATE fails as a whole: no new version, and the row
                // keeps its value.
                failsWith(engine.execute("UPDATE '" + table + "' SET x = 10.0 / 0"), Kind.INVALID,
                        "division by zero");
                assertFalse(Files.exists(Path.of(table, "_delta_log", "00000000000000000001.json")));
                assertEquals(1.0, read(table).rows().getFirst().get("x"));
            }
        }

        @Nested
        class DMLFailsClosedNoSilentDegrade {

            @Test
            void testUPDATEWHEREOnAnUnknownColumnThrows() {
                write(table, t(0, 1, 2));
                failsWith(engine.execute("UPDATE '" + table + "' SET name = 'X' WHERE missing = 1"), Kind.INVALID);
                assertEquals(Map.of(0L, "n0", 1L, "n1", 2L, "n2"), names());
            }

            @Test
            void testUPDATESETToAnUnknownColumnThrowsNotNullWrite() {
                write(table, t(0, 1, 2));
                failsWith(engine.execute("UPDATE '" + table + "' SET name = missing WHERE id = 1"), Kind.INVALID);
                assertEquals(Map.of(0L, "n0", 1L, "n1", 2L, "n2"), names());
            }

            @Test
            void testUPDATEWHEREThatIsANonBooleanExpressionThrows() {
                write(table, t(0, 1, 2));
                failsWith(engine.execute("UPDATE '" + table + "' SET name = 'X' WHERE id"), Kind.INVALID);
            }
        }
    }

    @Nested
    class MutationEdgeCases {

        private static Table rows() {
            return table(List.of(Field.of("id", DataType.INT64, false), Field.of("v", DataType.INT64),
                    Field.of("name", DataType.STRING, false)), row(0L, 10L, "a"), row(1L, null, "b"), row(2L, 5L, "c"));
        }

        @Nested
        class DMLThreeValuedLogic {

            @Test
            void testUPDATEWHEREV5LeavesNULLAndEqualRowsUntouched() {
                write(table, rows());
                ok(engine.execute("UPDATE '" + table + "' SET name = 'X' WHERE v <> 5"));
                // v=10 matches; v=NULL is UNKNOWN (not matched); v=5 is false.
                assertEquals(Map.of(0L, "X", 1L, "b", 2L, "c"), names());
            }

            @Test
            void testUPDATEWHEREV5MatchesTheEqualRowOnlyNULLExcluded() {
                write(table, rows());
                ok(engine.execute("UPDATE '" + table + "' SET name = 'X' WHERE v = 5"));
                assertEquals(Map.of(0L, "a", 1L, "b", 2L, "X"), names());
            }
        }
    }
}
