package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * CASE and COALESCE: value coercion in memory, the typing by {@code commonType}, the coercion of each branch's values
 * and the evaluation of each branch only on the rows that reach it.
 */
class CaseTests {

    private SQLEngine engine;

    private static Set<Class<?>> classes(final Table table, final String name) {
        return table.column(name).value().orElseThrow().values().stream().map(Object::getClass)
                .collect(Collectors.toSet());
    }

    private static List<String> texts(final Table table, final String name) {
        return table.rows().stream().map(row -> String.valueOf(row.get(name))).toList();
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", Table.of("t", List.of(
                IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L), false).value(),
                ListColumn.of("d", DataType.DECIMAL, List.of(BigInteger.valueOf(150), BigInteger.valueOf(250),
                        BigInteger.valueOf(350)), true).value()),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.decimal("d", 10, 2)))).value()));
        ok(engine.register("u", Table.of("u", List.of(
                IntegerColumn.of("a", DataType.INT64, List.of(1L, 2L, 3L, 4L), false).value(),
                StringColumn.of("s", List.of("x", "y", "z", "w"), false).value()),
                new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("s", DataType.STRING, false))))
                .value()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    private List<Object> column(final String sql) {
        return query(sql).column(0).values();
    }

    // CASE / COALESCE value coercion

    @Test
    void testAMixedIntFloatCASEHoldsDoublesNotInts() {
        final var t = query("SELECT CASE WHEN id > 1 THEN 1 ELSE CAST(2.5 AS DOUBLE) END AS c FROM t");
        assertEquals(DataType.FLOAT64, t.schema().field("c").orElseThrow().type());
        assertEquals(Set.of(Double.class), classes(t, "c"));
        assertEquals(List.of(2.5, 1.0, 1.0), t.column("c").value().orElseThrow().values());
    }

    @Test
    void testAMixedIntFloatCASESurvivesAParquetWrite(@TempDir final Path directory) {
        // The dtype lie surfaced here as "int is not a subtype of double".
        final var t = query("SELECT CASE WHEN id > 1 THEN 1 ELSE CAST(2.5 AS DOUBLE) END AS c FROM t");
        final var path = CTETests.parquet(directory.resolve("case.parquet"), t);
        assertEquals(List.of(2.5, 1.0, 1.0), ok(new ParquetReader(ParquetOptions.defaults()).read(new LocalStorage(),
                Location.file(path), ScanOptions.defaults())).column("c").value().orElseThrow().values());
    }

    @Test
    void testADecimalCASEKeepsItsScale() {
        final var t = query("SELECT CASE WHEN id > 0 THEN d ELSE d END AS c FROM t");
        assertEquals(DataType.DECIMAL, t.schema().field("c").orElseThrow().type());
        assertEquals(2, t.schema().field("c").orElseThrow().scale());
        assertEquals("1.50", t.rows().getFirst().get("c").toString());
    }

    @Test
    void testADecimalCASEWithAnIntBranchHoldsBigInt() {
        final var t = query("SELECT CASE WHEN id > 2 THEN d ELSE 0 END AS c FROM t");
        assertEquals(DataType.DECIMAL, t.schema().field("c").orElseThrow().type());
        assertEquals(Set.of(BigInteger.class), classes(t, "c"));
        assertEquals(List.of("0.00", "0.00", "3.50"), texts(t, "c"));
    }

    @Test
    void testDISTINCTOverADecimalCASEDoesNotSplitOneValue() {
        assertEquals(2, query("SELECT DISTINCT CASE WHEN id > 2 THEN d ELSE 0 END AS c FROM t").size()); // {0.00, 3.50}
    }

    @Test
    void testCOALESCECoercesPerRowTooNotJustVectorized() {
        final var t = query("SELECT COALESCE(id, CAST(2.5 AS DOUBLE)) AS c FROM t "
                + "WHERE COALESCE(id, CAST(2.5 AS DOUBLE)) > 1");
        assertEquals(Set.of(Double.class), classes(t, "c"));
        assertEquals(List.of(2.0, 3.0), t.column("c").value().orElseThrow().values());
    }

    @Test
    void testCOALESCEOverADecimalKeepsItsScaleAndHoldsBigInt() {
        final var t = query("SELECT COALESCE(d, 0) AS c FROM t");
        assertEquals(DataType.DECIMAL, t.schema().field("c").orElseThrow().type());
        assertEquals(2, t.schema().field("c").orElseThrow().scale());
        assertEquals(Set.of(BigInteger.class), classes(t, "c"));
        assertEquals("1.50", t.rows().getFirst().get("c").toString());
    }

    @Test
    void testAPlainCASEWithOneTypeIsUnaffected() {
        assertEquals(List.of("lo", "hi", "hi"), column("SELECT CASE WHEN id > 1 THEN 'hi' ELSE 'lo' END AS c FROM t"));
    }

    @Test
    void testACASEWithNoELSEStillYieldsNULL() {
        assertEquals(List.of("null", "null", "1.5"), texts(query("SELECT CASE WHEN id > 2 THEN 1.5 END AS c FROM t"),
                "c"));
    }

    // Typing, coercion and evaluation

    @Test
    void testBranchesOfDifferentTypesTakeTheirCommonType() {
        final var t = query("SELECT CASE WHEN a > 2 THEN CAST(1.5 AS DECIMAL(5,2)) ELSE CAST(2.5 AS DOUBLE) END AS c "
                + "FROM u");
        // A decimal beside a DOUBLE is a DOUBLE, as in standard SQL.
        assertEquals(List.of(DataType.FLOAT64), t.schema().fields().stream().map(Field::type).toList());
        assertEquals(List.of("2.5", "2.5", "1.5", "1.5"), texts(t, "c"));
        // A number beside a string has no common type.
        failsWith(engine.execute("SELECT CASE WHEN a > 2 THEN 1 ELSE 'x' END AS b FROM u"), Kind.INVALID,
                "CASE has no common type for int32 and string branches");
        failsWith(engine.execute("SELECT CASE WHEN a > 2 THEN a ELSE s END AS e FROM u"), Kind.INVALID,
                "CASE has no common type for int64 and string branches");
    }

    @Test
    void testANULLBranchTakesTheOtherBranchesType() {
        final var t = query("SELECT CASE WHEN a > 2 THEN NULL ELSE 1 END AS b, CASE WHEN a > 2 THEN NULL END AS c "
                + "FROM u");
        assertEquals(List.of(DataType.INT32, DataType.NULL), t.schema().fields().stream().map(Field::type).toList());
        assertEquals(Arrays.asList(1L, 1L, null, null), t.column("b").value().orElseThrow().values());
        assertEquals(Arrays.asList(null, null, null, null), t.column("c").value().orElseThrow().values());
    }

    @Test
    void testASimpleCASECompares() {
        final var t = query("SELECT CASE a WHEN 1 THEN 'one' ELSE 'other' END FROM u");
        assertEquals(List.of("expr"), t.schema().names());
        assertEquals(List.of("one", "other", "other", "other"), t.column("expr").value().orElseThrow().values());
    }

    /**
     * A WHEN condition must be boolean, as a WHERE condition must; NULL holds on no row.
     */
    @Test
    void testAConditionThatIsNotBooleanIsInvalid() {
        failsWith(engine.execute("SELECT CASE WHEN a THEN 1 ELSE 0 END FROM u"), Kind.INVALID,
                "A CASE WHEN condition must be boolean, not int64; compare it (for example x <> 0)");
        failsWith(engine.execute("SELECT CASE WHEN CASE WHEN a > 1 THEN 'yes' ELSE 'no' END THEN 1 ELSE 0 END "
                + "FROM u"), Kind.INVALID, "A CASE WHEN condition must be boolean, not string");
        failsWith(engine.execute("SELECT CASE WHEN s THEN 1 ELSE 0 END FROM u"), Kind.INVALID,
                "A CASE WHEN condition must be boolean, not string");
        assertEquals(List.of(0L, 0L, 0L, 0L), column("SELECT CASE WHEN NULL THEN 1 ELSE 0 END FROM u"));
    }

    @Test
    void testCASEAndCOALESCEInWhere() {
        assertEquals(List.of(3L, 4L), column("SELECT a FROM u WHERE CASE WHEN a > 2 THEN true ELSE false END"));
        assertEquals(List.of(3L, 4L), column("SELECT a FROM u WHERE COALESCE(NULL, a > 2)"));
    }

    @Test
    void testABranchIsEvaluatedOnlyOnTheRowsThatReachIt() {
        assertEquals(List.of(0L), column("SELECT CASE WHEN a > 1 THEN 9223372036854775807 + a ELSE 0 END FROM u "
                + "WHERE a < 2"));
        assertEquals(List.of(1L, 2L, 3L, 4L), column("SELECT COALESCE(a, 9223372036854775807 + a) FROM u"));
        failsWith(engine.execute("SELECT CASE WHEN a > 1 THEN 9223372036854775807 + a ELSE 0 END FROM u"),
                Kind.INVALID, "integer overflow in \"expr\": 9223372036854775807 + 2 exceeds the signed 64-bit range "
                        + "(cast an operand to a wider/decimal type)");
    }

    @Test
    void testDecimalBranchesAreLiftedToTheWidestScale() {
        final var t = query("SELECT CASE WHEN a > 2 THEN CAST(1.5 AS DECIMAL(5,1)) ELSE CAST(2.25 AS DECIMAL(5,2)) END "
                + "AS c, COALESCE(CAST(NULL AS DECIMAL(5,1)), CAST(1.5 AS DECIMAL(5,1)), "
                + "CAST(2.25 AS DECIMAL(5,2))) AS e FROM u");
        assertEquals(List.of(2, 2), List.of(t.schema().fields().getFirst().scale(), t.schema().get(1).scale()));
        assertEquals(List.of("2.25", "2.25", "1.50", "1.50"), texts(t, "c"));
        assertEquals(List.of("1.50", "1.50", "1.50", "1.50"), texts(t, "e"));
    }

    @Test
    void testALaterCOALESCEArgumentIsEvaluatedOnlyOnTheRowsLeftNULL() {
        assertEquals(List.of(9223372036854775807L, 2L, 3L, 4L),
                column("SELECT COALESCE(CASE WHEN a < 2 THEN NULL ELSE a END, 9223372036854775806 + a) FROM u"));
    }

    @Test
    void testCOALESCETakesTheCommonTypeOfItsArguments() {
        final var t = query("SELECT COALESCE(NULL, a), COALESCE(NULL), "
                + "COALESCE(CAST(1.5 AS DECIMAL(5,2)), CAST(2.5 AS DOUBLE)) FROM u");
        // A decimal beside a DOUBLE is a DOUBLE, as in standard SQL.
        assertEquals(List.of(DataType.INT64, DataType.NULL, DataType.FLOAT64),
                t.schema().fields().stream().map(Field::type).toList());
        assertEquals("{COALESCE=1, COALESCE_2=null, COALESCE_3=1.5}", t.row(0).toString());
        // A string beside a number has no common type.
        failsWith(engine.execute("SELECT COALESCE(s, a) FROM u"), Kind.INVALID,
                "COALESCE has no common type for string and int64 branches");
    }

    /**
     * An exact number beside an approximate one is approximate, as in standard SQL and DuckDB. The decimal
     * branch's value is read at its scale.
     */
    @Test
    void testADecimalBesideADOUBLEIsADOUBLE() {
        final var t = query("SELECT CASE WHEN a > 2 THEN CAST(1.25 AS DECIMAL(5,2)) ELSE CAST(a AS DOUBLE) END AS c, "
                + "COALESCE(CAST(NULL AS DECIMAL(5,2)), CAST(2.5 AS DOUBLE)) AS d FROM u");
        assertEquals(List.of(DataType.FLOAT64, DataType.FLOAT64),
                t.schema().fields().stream().map(Field::type).toList());
        assertEquals(List.of(1.0, 2.0, 1.25, 1.25), t.column("c").value().orElseThrow().values());
        assertEquals(List.of(2.5, 2.5, 2.5, 2.5), t.column("d").value().orElseThrow().values());
    }

    /**
     * A decimal written as text is at its scale (1.50). A decimal beside text has no common type, so it is CAST to
     * text first.
     */
    @Test
    void testADecimalCoercedToTextIsWrittenAtItsScale() {
        assertEquals(List.of("1.50", "1.50", "1.50", "1.50"),
                column("SELECT COALESCE(CAST(CAST(1.5 AS DECIMAL(5,2)) AS VARCHAR), 'x') FROM u"));
        assertEquals(List.of("x", "x", "0.50", "0.50"), column("SELECT CASE WHEN a > 2 THEN "
                + "CAST(CAST(0.5 AS DECIMAL(4,2)) AS VARCHAR) ELSE 'x' END FROM u"));
        failsWith(engine.execute("SELECT COALESCE(CAST(1.5 AS DECIMAL(5,2)), 'x') FROM u"), Kind.INVALID,
                "COALESCE has no common type for decimal and string branches");
    }

    @Test
    void testBranchesWithNoCommonTypeAreInvalid() {
        failsWith(engine.execute("SELECT CASE WHEN a > 2 THEN 1 ELSE CAST(a AS BOOLEAN) END FROM u"), Kind.INVALID,
                "CASE has no common type for int32 and boolean branches; CAST one to the other's type");
        failsWith(engine.execute("SELECT CASE WHEN a > 2 THEN true WHEN a > 1 THEN NULL ELSE 2.5 END FROM u"),
                Kind.INVALID, "CASE has no common type for boolean and decimal branches");
        failsWith(engine.execute("SELECT COALESCE(a, true) FROM u"), Kind.INVALID,
                "COALESCE has no common type for int64 and boolean branches");
    }

    /**
     * The types of CASE and COALESCE branches.
     */
    @Nested
    class BranchTypes {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        private List<DataType> types(final String sql) {
            return ok(fixture.execute(sql)).schema().fields().stream().map(Field::type).toList();
        }

        @Test
        void testANumberAndAStringBranchAreRejectedAtPlanTime() {
            for (final var sql : List.of("SELECT id FROM t WHERE COALESCE(age, 'none') > '25'",
                    "SELECT id FROM t WHERE CASE WHEN age > 0 THEN age ELSE 'n' END > '25'",
                    "SELECT id, COALESCE(name, 1) FROM t",
                    "SELECT CASE WHEN id = 1 THEN 'a' WHEN id = 2 THEN 2 END FROM t")) {
                failsWith(fixture.execute(sql), Kind.INVALID, "no common type");
            }
        }

        @Test
        void testAnIntegerAndADecimalBranchGiveADecimal() {
            final var sql = "SELECT CASE WHEN id = 1 THEN age ELSE 1.5 END FROM t ORDER BY id";
            assertEquals(List.of(DataType.DECIMAL), types(sql));
            assertEquals(List.of("30.0", "1.5", "1.5", "1.5", "1.5"),
                    JoinTests.values(fixture, sql).stream().map(row -> String.valueOf(row.getFirst())).toList());
        }

        @Test
        void testAFloatAndADecimalBranchGiveAFloat() {
            final var sql = "SELECT CASE WHEN id = 1 THEN salary ELSE 1.5 END FROM t ORDER BY id";
            assertEquals(List.of(DataType.FLOAT64), types(sql));
            assertEquals(List.of(List.of(70000.0), List.of(1.5), List.of(1.5), List.of(1.5), List.of(1.5)),
                    JoinTests.values(fixture, sql));
            assertEquals(List.of(List.of(2.5)),
                    JoinTests.values(fixture, "SELECT COALESCE(salary, 2.5) FROM t WHERE id = 4"));
        }

        @Test
        void testADateAndATimestampBranchGiveATimestamp() {
            final var sql = "SELECT CASE WHEN id = 1 THEN DATE '2024-01-01' "
                    + "ELSE TIMESTAMP '2024-01-02 10:00:00' END FROM t ORDER BY id";
            assertEquals(List.of(DataType.TIMESTAMP), types(sql));
            assertEquals(List.of(Instant.parse("2024-01-01T00:00:00Z")), JoinTests.values(fixture, sql).getFirst());
        }

        @Test
        void testNULLAndSameFamilyBranchesAreUnchanged() {
            assertEquals(List.of(List.of("x")),
                    JoinTests.values(fixture, "SELECT COALESCE(name, 'x') FROM t WHERE id = 4"));
            assertEquals(List.of(List.of(30L), Collections.singletonList((Object) null)), JoinTests.values(fixture,
                    "SELECT CASE WHEN id = 1 THEN age ELSE NULL END FROM t WHERE id < 3 ORDER BY id"));
            assertEquals(List.of(DataType.INT32), types("SELECT COALESCE(age, id, 5) FROM t"));
        }
    }

    /**
     * CASE and COALESCE evaluate a branch only on the rows that reach it: 3037000500 squared overflows int64, 999
     * squared does not.
     */
    @Nested
    class CASEAndCOALESCEEvaluateABranchOnlyOnRowsThatReachIt {

        private SQLEngine engine;

        @BeforeEach
        void setup() {
            engine = ok(SQLEngine.open(EngineOptions.defaults()));
            ok(engine.register("t", Table.of("t", List.of(
                    IntegerColumn.of("x", DataType.INT64, List.of(999L, 3037000500L, 2L), false).value(),
                    IntegerColumn.of("a", DataType.INT64, Arrays.asList(1L, 2L, null), true).value()),
                    new Schema(List.of(Field.of("x", DataType.INT64, false), Field.of("a", DataType.INT64, true))))
                    .value()));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        private List<Object> values(final String sql) {
            return ok(engine.execute(sql)).column(0).values();
        }

        @Test
        void testACASEBranchGuardedAgainstOverflow() {
            assertEquals(List.of(998001L, 0L, 4L), values("SELECT CASE WHEN x < 1000 THEN x * x ELSE 0 END FROM t"));
        }

        @Test
        void testALaterWHENIsNotEvaluatedOnRowsAnEarlierOneTook() {
            assertEquals(List.of(1L, 0L, 2L),
                    values("SELECT CASE WHEN x > 1000 THEN 0 WHEN x * x > 10 THEN 1 ELSE 2 END FROM t"));
        }

        @Test
        void testACOALESCEArgumentAfterANonNULLOne() {
            assertEquals(List.of(2L, 4L), values("SELECT COALESCE(a, x * x) FROM t WHERE x <> 999"));
        }

        @Test
        void testAnOverflowOnARowThatReachesTheBranchStillFails() {
            failsWith(engine.execute("SELECT CASE WHEN x > 0 THEN x * x END FROM t"), Kind.INVALID);
            failsWith(engine.execute("SELECT COALESCE(NULL, x * x) FROM t"), Kind.INVALID);
        }
    }
}
