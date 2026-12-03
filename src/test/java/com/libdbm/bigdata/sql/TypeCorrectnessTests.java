package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The output types of a query: real column types pass through, numeric edges, SUM overflow, the types of set
 * operations and VALUES, and an int16 key that stays int16.
 */
class TypeCorrectnessTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    /**
     * A table of {@code id} int64, {@code amount} float64, {@code name} text, {@code active}.
     */
    private static Table typed() {
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(3L, 1L, 2L), false)),
                ok(FloatColumn.of("amount", DataType.FLOAT64, List.of(1.5, 2.5, 3.5), false)),
                ok(StringColumn.of("name", List.of("a", "b", "c"))),
                ok(BoolColumn.of("active", List.of(true, false, true), false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("amount", DataType.FLOAT64, false),
                        Field.of("name", DataType.STRING, true), Field.of("active", DataType.BOOLEAN, false)))));
    }

    private static DataType type(final Table result, final String name) {
        return result.schema().field(name).orElseThrow().type();
    }

    private static SQLEngine summing(final List<Long> values) {
        final var e = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(e.register("t", ok(Table.of("t", List.of(ok(IntegerColumn.of("v", DataType.INT64, values, false))),
                new Schema(List.of(Field.of("v", DataType.INT64)))))));
        return e;
    }

    private static Object sum(final List<Long> values) {
        try (var e = summing(values)) {
            return ok(e.execute("SELECT SUM(v) AS s FROM t")).rows().getFirst().get("s");
        }
    }

    // Output types of plain queries

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", typed()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testColumnPassthroughPreservesRealTypesNotTheStringPlaceholder() {
        final var r = ok(engine.execute("SELECT id, amount, name, active FROM t"));
        assertEquals(DataType.INT64, type(r, "id"));
        assertEquals(DataType.FLOAT64, type(r, "amount"));
        assertEquals(DataType.STRING, type(r, "name"));
        assertEquals(DataType.BOOLEAN, type(r, "active"));
    }

    @Test
    void testArithmeticResultTypesMatchTheKernel() {
        final var r = ok(engine.execute("SELECT id + 1 AS a, amount / 2 AS b, id + amount AS c, id * id AS d FROM t"));
        assertEquals(DataType.INT64, type(r, "a"));
        assertEquals(DataType.FLOAT64, type(r, "b"));
        assertEquals(DataType.FLOAT64, type(r, "c"));
        assertEquals(DataType.INT64, type(r, "d"));
    }

    @Test
    void testStringFunctionsAndCAST() {
        final var r = ok(engine.execute("SELECT UPPER(name) AS u, LENGTH(name) AS l, CAST(id AS DOUBLE) AS d, "
                + "CAST(id AS VARCHAR) AS s FROM t"));
        assertEquals(DataType.STRING, type(r, "u"));
        assertEquals(DataType.INT64, type(r, "l"));
        assertEquals(DataType.FLOAT64, type(r, "d"));
        assertEquals(DataType.STRING, type(r, "s"));
    }

    @Test
    void testAggregateResultTypes() {
        final var r = ok(engine.execute("SELECT COUNT(*) AS c, SUM(id) AS s, AVG(id) AS a, MIN(id) AS mn, "
                + "MAX(amount) AS mx FROM t"));
        assertEquals(DataType.INT64, type(r, "c"));
        assertEquals(DataType.DECIMAL, type(r, "s"));
        assertEquals(DataType.FLOAT64, type(r, "a"));
        assertEquals(DataType.INT64, type(r, "mn"));
        assertEquals(DataType.FLOAT64, type(r, "mx"));
    }

    @Test
    void testEveryOutputColumnTypeEqualsItsSchemaFieldNoMislabel() {
        final var r = ok(engine.execute("SELECT id, id + 1 AS a, amount / 2 AS b, UPPER(name) AS u FROM t"));
        for (final var field : r.schema().fields()) {
            assertEquals(field.type(), r.column(field.name()).value().orElseThrow().type(), field.name());
        }
    }

    // Numeric edges

    @Test
    void testGROUPBYOutputTypesAreCorrectAndSpillInvariant() {
        try (var plain = ok(SQLEngine.open(EngineOptions.builder().threshold(0).build()))) {
            ok(plain.register("t", typed()));
            final var r = ok(plain.execute("SELECT active, SUM(id) AS s, COUNT(*) AS c FROM t GROUP BY active"));
            assertEquals(DataType.BOOLEAN, type(r, "active"));
            assertEquals(DataType.DECIMAL, type(r, "s"));
            assertEquals(DataType.INT64, type(r, "c"));
        }
    }

    @Test
    void testNarrowIntInt8SurvivesASpillingSortWithItsTypeIntact() {
        final var small = IntStream.range(0, 2000).mapToObj(i -> (long) (i % 251) - 125).toList();
        final var t = ok(Table.of("t", List.of(ok(IntegerColumn.of("small", DataType.INT8, small, false))),
                new Schema(List.of(Field.of("small", DataType.INT8, false)))));
        // A threshold of 512 bytes against about 2 KiB of int8 data forces the sort to spill.
        try (var spilling = ok(SQLEngine.open(EngineOptions.builder().threshold(512).directory(directory).build()))) {
            ok(spilling.register("t", t));
            final var r = ok(spilling.execute("SELECT small FROM t ORDER BY small"));
            assertEquals(DataType.INT8, type(r, "small"));
            assertEquals(small.stream().sorted().toList(), r.column("small").value().orElseThrow().values());
        }
    }

    private SQLEngine edges() {
        final var e = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(e.register("t", ok(Table.of("t", List.of(
                ok(FloatColumn.of("x", DataType.FLOAT64, List.of(1e30, Double.POSITIVE_INFINITY, Double.NaN, 1.5),
                        false)),
                ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L, 4L), false))),
                new Schema(List.of(Field.of("x", DataType.FLOAT64), Field.of("id", DataType.INT64)))))));
        return e;
    }

    /**
     * An out-of-range or non-finite value is an error, as in standard SQL, never a NULL.
     */
    @Test
    void testCASTOfAnOutOfRangeNonFiniteDoubleToIntIsAnErrorNoCrash() {
        try (var e = edges()) {
            // An out-of-range or non-finite value fails the query as INVALID.
            failsWith(e.execute("SELECT CAST(x AS BIGINT) AS r FROM t"), Kind.INVALID,
                    "CAST value 1e+30 is out of range for int64");
            failsWith(e.execute("SELECT CAST(x AS BIGINT) AS r FROM t WHERE id = 2"), Kind.INVALID,
                    "CAST value Infinity is out of range for int64");
            failsWith(e.execute("SELECT CAST(x AS BIGINT) AS r FROM t WHERE id = 3"), Kind.INVALID,
                    "CAST value NaN is out of range for int64");
            // 1.5 is in range and rounds half away from zero.
            assertEquals(List.of(2L), ok(e.execute("SELECT CAST(x AS BIGINT) AS r FROM t WHERE id = 4")).column("r")
                    .value().orElseThrow().values());
        }
    }

    // SUM overflow

    @Test
    void testROUNDWithAnExtremeExponentDoesNotReturnInfinityNaN() {
        try (var e = edges()) {
            final var v = (Double) ok(e.execute("SELECT ROUND(x, 400) AS r FROM t WHERE id = 4")).rows().getFirst()
                    .get("r");
            assertTrue(Double.isFinite(v));
            assertEquals(1.5, v, 1e-9);
        }
    }

    @Test
    void testNegativeLIMITFailsLoudInsteadOfSilentlyReturningEmpty() {
        try (var e = edges()) {
            failsWith(e.execute("SELECT id FROM t LIMIT -1"), Kind.INVALID);
        }
    }

    @Test
    void testSUMPast2To63DoesNotOverflowWasASilentNegative() {
        // 3 x 8e18 = 2.4e19 > int64 max (about 9.2e18): would wrap to negative.
        final var big = 8000000000000000000L;
        assertEquals(new Decimal(new BigInteger("24000000000000000000"), 0), sum(List.of(big, big, big)));
    }

    @Test
    void testSUMStaysExactPast2To53NoFloat64PrecisionLoss() {
        // (2^53 + 1) twice = 2^54 + 2; float64 would round to 2^54.
        final var big = (1L << 53) + 1;
        assertEquals(new Decimal(BigInteger.valueOf(big).add(BigInteger.valueOf(big)), 0), sum(List.of(big, big)));
    }

    @Test
    void testTheIntegerSUMColumnIsABigIntBackedDecimal() {
        try (var e = summing(List.of(1L, 2L, 3L))) {
            final var r = ok(e.execute("SELECT SUM(v) AS s FROM t"));
            assertEquals(DataType.DECIMAL, r.column("s").value().orElseThrow().type());
            assertEquals(new Decimal(BigInteger.valueOf(6), 0), r.rows().getFirst().get("s"));
        }
    }

    @Test
    void testSUMOverAFloatingColumnStaysFloat64() {
        try (var e = ok(SQLEngine.open(EngineOptions.defaults()))) {
            ok(e.register("f", ok(Table.of("f", List.of(ok(FloatColumn.of("x", DataType.FLOAT64, List.of(1.5, 2.5),
                    false))), new Schema(List.of(Field.of("x", DataType.FLOAT64)))))));
            assertEquals(4.0, ok(e.execute("SELECT SUM(x) AS s FROM f")).rows().getFirst().get("s"));
        }
    }

    // Binary and unified types, as SQL over the correctness tables

    @Test
    void testBranchesWithNoCommonTypeAreAnError() {
        try (var fixture = JoinTests.correctness(EngineOptions.defaults())) {
            failsWith(fixture.execute("SELECT CASE WHEN id > 1 THEN age ELSE 'n' END FROM t"), Kind.INVALID,
                    "CASE has no common type");
        }
    }

    @Test
    void testAComparisonWithNoCommonTypeIsAnError() {
        try (var fixture = JoinTests.correctness(EngineOptions.defaults())) {
            failsWith(fixture.execute("SELECT (age > 25) = 1 FROM t"), Kind.INVALID,
                    "Cannot compare a boolean with an int32");
            failsWith(fixture.execute("SELECT name = DATE '2024-01-01' FROM t"), Kind.INVALID,
                    "Cannot compare a string with a date");
            assertEquals(DataType.BOOLEAN, type(ok(fixture.execute("SELECT NULL = (age > 25) AS b FROM t")), "b"));
        }
    }

    // Set operation and VALUES types

    @Test
    void testADATEWithATIMESTAMPGivesATIMESTAMP() {
        try (var fixture = JoinTests.correctness(EngineOptions.defaults())) {
            final var sql = "SELECT DATE '2024-01-01' AS d UNION ALL SELECT TIMESTAMP '2024-01-01 10:00:00'";
            assertEquals(DataType.TIMESTAMP, type(ok(fixture.execute(sql)), "d"));
            assertEquals(List.of(List.of(Instant.parse("2024-01-01T00:00:00Z")),
                    List.of(Instant.parse("2024-01-01T10:00:00Z"))), JoinTests.values(fixture, sql));
            // The same column in VALUES.
            assertEquals(DataType.TIMESTAMP, type(ok(fixture.execute("SELECT * FROM VALUES (DATE '2024-01-01'), "
                    + "(TIMESTAMP '2024-01-01 10:00:00') v(d)")), "d"));
        }
    }

    /**
     * Branches with no common type are INVALID, as set operations and VALUES report a type error.
     */
    @Test
    void testBranchesWithNoCommonTypeAreASchemaError() {
        try (var fixture = JoinTests.correctness(EngineOptions.defaults())) {
            for (final var sql : List.of("SELECT id AS k FROM t UNION ALL SELECT 'x' AS k",
                    "SELECT name FROM t UNION SELECT age FROM t", "SELECT column1 FROM VALUES (1), ('x')")) {
                failsWith(fixture.execute(sql), Kind.INVALID, "no common type");
            }
            failsWith(fixture.execute("SELECT column1 FROM VALUES (1), ('x')"), Kind.INVALID,
                    "VALUES column 1 has no common type (int32 vs string); CAST one value to the other's type");
            failsWith(fixture.execute("SELECT name FROM t UNION SELECT age FROM t"), Kind.INVALID,
                    "Set operation column 1 has no common type (string vs int32); CAST one branch to the other's type");
        }
    }

    @Test
    void testADOUBLEWithADECIMALGivesADOUBLE() {
        try (var fixture = JoinTests.correctness(EngineOptions.defaults())) {
            final var union = "SELECT salary AS x FROM t UNION ALL SELECT 0.1";
            assertEquals(DataType.FLOAT64, type(ok(fixture.execute(union)), "x"));
            final var values = JoinTests.values(fixture, union);
            assertTrue(values.containsAll(List.of(List.of(0.1), List.of(600.5))), values::toString);
            final var sums = "SELECT SUM(salary) AS s FROM t UNION ALL SELECT SUM(age) AS s FROM t";
            assertEquals(DataType.FLOAT64, type(ok(fixture.execute(sums)), "s"));
            assertEquals(List.of(List.of(215600.5), List.of(168.0)), JoinTests.values(fixture, sums));
            assertEquals(5, JoinTests.values(fixture, "SELECT salary AS k FROM t INTERSECT "
                    + "SELECT CAST(salary AS DECIMAL(10,1)) AS k FROM t").size());
        }
    }

    @Test
    void testVALUESWithADECIMALAndADOUBLECellIsDOUBLE() {
        try (var fixture = JoinTests.correctness(EngineOptions.defaults())) {
            final var sql = "SELECT column1 FROM VALUES (0.5), (CAST('NaN' AS DOUBLE))";
            assertEquals(DataType.FLOAT64, type(ok(fixture.execute(sql)), "column1"));
            final var rows = JoinTests.values(fixture, sql);
            assertEquals(List.of(0.5), rows.getFirst());
            assertTrue(Double.isNaN((Double) rows.getLast().getFirst()));
        }
    }

    // An int16 is rebuilt as int16, not int32; "Kernels.fromValues keeps int16" is in KernelsTests

    @Test
    void testGROUPBYOnAnInt16ColumnReturnsAnInt16Key() {
        try (var e = ok(SQLEngine.open(EngineOptions.defaults()))) {
            ok(e.register("t", ok(Table.of("t", List.of(ok(IntegerColumn.of("v", DataType.INT16, List.of(1L, 2L, 1L,
                    2L), false))), new Schema(List.of(Field.of("v", DataType.INT16, false)))))));
            final var r = ok(e.execute("SELECT v, COUNT(*) AS c FROM t GROUP BY v"));
            assertEquals(DataType.INT16, type(r, "v"));
            assertEquals(2, r.size());
        }
    }
}
