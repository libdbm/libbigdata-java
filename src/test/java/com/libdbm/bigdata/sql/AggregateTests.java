package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Aggregates: aggregate expressions, aggregates over a decimal column, DISTINCT aggregates over by-identity values,
 * DISTINCT bounding in memory, nested aggregate hoisting, aggregate output naming, aggregates over binary columns,
 * the typing of keys, NULL literals and mixed comparisons, and {@code FILTER (WHERE ...)}, by standard SQL and
 * DuckDB.
 *
 * <p>Where a query's row order does not matter, the rows are compared sorted.
 */
class AggregateTests {

    private SQLEngine engine;

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private static BigInteger big(final long value) {
        return BigInteger.valueOf(value);
    }

    // A row's decimal value, from its unscaled value and scale.
    private static Decimal decimal(final long unscaled, final int scale) {
        return new Decimal(BigInteger.valueOf(unscaled), scale);
    }

    private static Decimal decimal(final long value) {
        return decimal(value, 0);
    }

    private static Table semantic() {
        return ok(Table.rows("t", List.of(row("g", 1L, "x", 1L, "s", "a"), row("g", 1L, "x", 1L, "s", "a"),
                row("g", 1L, "x", 1L, "s", "b"), row("g", 1L, "x", 10L, "s", "a"), row("g", 2L, "x", 3L, "s", "c"),
                row("g", 2L, "x", 3L, "s", "c"))));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    private List<Map<String, Object>> run(final String sql) {
        return query(sql).rows();
    }

    // aggregate expressions

    // The rows in the order of their text, for a query whose row order does not matter.
    private List<Map<String, Object>> sorted(final String sql) {
        final var rows = new ArrayList<>(run(sql));
        rows.sort(Comparator.comparing(Object::toString));
        return rows;
    }

    // k=a: x=[1,1,3]; k=b: x=[10].
    private void expressions() {
        ok(engine.register("t", ok(Table.rows("t", List.of(row("k", "a", "x", 1L), row("k", "a", "x", 1L),
                row("k", "a", "x", 3L), row("k", "b", "x", 10L))))));
    }

    private Object value(final String select) {
        final var rows = run("SELECT " + select + " FROM t");
        assertEquals(1, rows.size());
        return rows.getFirst().values().iterator().next();
    }

    @Test
    void testArithmeticAroundAnAggregate() {
        expressions();
        final var t = query("SELECT SUM(x) + 1 AS r FROM t");
        assertEquals(decimal(16), t.rows().getFirst().get("r"));
        final var field = t.schema().fields().getFirst();
        assertEquals(List.of(DataType.DECIMAL, 0), List.of(field.type(), field.scale()));
    }

    @Test
    void testTwoDifferentAggregatesInOneExpression() {
        expressions();
        // SUM(x)=15, COUNT(*)=4 -> 3.75
        assertEquals(3.75, value("SUM(x) / COUNT(*) AS r"));
    }

    @Test
    void testAnAggregateInsideAScalarFunction() {
        expressions();
        assertEquals(3.75, value("ROUND(AVG(x), 2) AS r"));
    }

    @Test
    void testAnAggregateInsideCASE() {
        expressions();
        assertEquals(1L, value("CASE WHEN SUM(x) > 5 THEN 1 ELSE 0 END AS r"));
    }

    @Test
    void testAnAggregateUnderUnaryMinus() {
        expressions();
        assertEquals(decimal(-15), value("-SUM(x) AS r"));
    }

    @Test
    void testAnAggregateInsideCAST() {
        expressions();
        assertEquals(15.0, value("CAST(SUM(x) AS DOUBLE) AS r"));
    }

    @Test
    void testAnAggregateUnderNOT() {
        expressions();
        assertEquals(false, value("NOT (SUM(x) > 5) AS r"));
    }

    @Test
    void testAnAggregateInsideIN() {
        expressions();
        assertEquals(true, value("SUM(x) IN (14, 15) AS r"));
    }

    @Test
    void testAnExpressionOverAGroupedAggregate() {
        expressions();
        assertEquals(List.of(row("k", "a", "d", decimal(10)), row("k", "b", "d", decimal(20))),
                sorted("SELECT k, SUM(x) * 2 AS d FROM t GROUP BY k"));
    }

    @Test
    void testAGroupKeyAndAnAggregateInOneExpression() {
        expressions();
        assertEquals(List.of(row("m", 0L, "s", decimal(11)), row("m", 1L, "s", decimal(6))),
                sorted("SELECT x % 2 AS m, SUM(x) + 1 AS s FROM t GROUP BY x % 2"));
    }

    @Test
    void testABareAggregateAndANestedOneOverTheSameInput() {
        expressions();
        assertEquals(List.of(row("s", decimal(15), "s1", decimal(16))),
                run("SELECT SUM(x) AS s, SUM(x) + 1 AS s1 FROM t"));
    }

    @Test
    void testANestedDISTINCTAggregate() {
        expressions();
        assertEquals(List.of(row("k", "a", "c", 3L), row("k", "b", "c", 2L)),
                sorted("SELECT k, COUNT(DISTINCT x) + 1 AS c FROM t GROUP BY k"));
    }

    @Test
    void testSUMX1() {
        expressions();
        assertEquals(run("SELECT s + 1 AS r FROM (SELECT SUM(x) AS s FROM t) sub"),
                run("SELECT SUM(x) + 1 AS r FROM t"));
    }

    @Test
    void testROUNDAVGX2() {
        expressions();
        assertEquals(run("SELECT ROUND(a, 2) AS r FROM (SELECT AVG(x) AS a FROM t) sub"),
                run("SELECT ROUND(AVG(x), 2) AS r FROM t"));
    }

    @Test
    void testGroupedSUMX2() {
        expressions();
        assertEquals(sorted("SELECT k, s * 2 AS r FROM (SELECT k, SUM(x) AS s FROM t GROUP BY k) sub"),
                sorted("SELECT k, SUM(x) * 2 AS r FROM t GROUP BY k"));
    }

    @Test
    void testAnAggregateAbsentFromTheSELECTListResolves() {
        expressions();
        assertEquals(List.of(row("k", "b")), run("SELECT k FROM t GROUP BY k HAVING SUM(x) > 5"));
    }

    @Test
    void testANestedAggregateResolves() {
        expressions();
        assertEquals(List.of(row("k", "b")), run("SELECT k FROM t GROUP BY k HAVING SUM(x) + 1 > 6"));
    }

    @Test
    void testAggregatesOverDifferentExpressionsDoNotCollide() {
        expressions();
        assertEquals(List.of(), run("SELECT k, SUM(x + 1) AS a, SUM(x * 100) AS b FROM t GROUP BY k "
                + "HAVING SUM(x + 1) > 500"));
    }

    @Test
    void testADISTINCTAggregateDoesNotCollideWithAPlainOne() {
        expressions();
        assertEquals(List.of(row("k", "a", "c", 2L)),
                run("SELECT k, COUNT(DISTINCT x) AS c FROM t GROUP BY k HAVING COUNT(x) > 2"));
    }

    @Test
    void testAnAggregateSharedWithTheSELECTListStillResolves() {
        expressions();
        assertEquals(List.of(row("k", "b", "s", decimal(10))),
                run("SELECT k, SUM(x) AS s FROM t GROUP BY k HAVING SUM(x) > 5"));
    }

    @Test
    void testAnAggregateUnderSELECTDoesNotLeakItsColumn() {
        expressions();
        // `SELECT *` under GROUP BY lists every column, each grouped; HAVING's `__agg$i` column is trimmed.
        final var t = query("SELECT * FROM t GROUP BY k, x HAVING SUM(x) > 5");
        assertEquals(List.of("k", "x"), t.schema().names());
        assertEquals(List.of(row("k", "b", "x", 10L)), t.rows());
        failsWith(engine.execute("SELECT * FROM t GROUP BY k HAVING SUM(x) > 5"), Kind.INVALID,
                "\"x\" must appear in the GROUP BY");
    }

    @Test
    void testABareAggregateIsStillNamedForItsFunction() {
        expressions();
        assertEquals(List.of("SUM"), query("SELECT SUM(x) FROM t").schema().names());
    }

    @Test
    void testAnExplicitAliasStillWins() {
        expressions();
        assertEquals(List.of("total"), query("SELECT SUM(x) AS total FROM t").schema().names());
    }

    @Test
    void testORDERBYAnAggregateAliasStillWorks() {
        expressions();
        assertEquals(List.of(row("k", "b", "s", decimal(10)), row("k", "a", "s", decimal(5))),
                run("SELECT k, SUM(x) AS s FROM t GROUP BY k ORDER BY s DESC"));
    }

    @Test
    void testORDERBYAnAggregateWrittenOutInFull() {
        expressions();
        assertEquals(List.of(row("k", "a", "s", decimal(5)), row("k", "b", "s", decimal(10))),
                run("SELECT k, SUM(x) AS s FROM t GROUP BY k ORDER BY SUM(x)"));
    }

    @Test
    void testORDERBYAnAggregateThatIsNotSelected() {
        expressions();
        // The aggregate is computed and sorted on, then trimmed: its `__agg$i` column does not leak.
        final var t = query("SELECT k FROM t GROUP BY k ORDER BY SUM(x) DESC");
        assertEquals(List.of("k"), t.schema().names());
        assertEquals(List.of(row("k", "b"), row("k", "a")), t.rows());
    }

    @Test
    void testORDERBYAnAggregateUnderSELECTDoesNotLeakIt() {
        expressions();
        final var t = query("SELECT * FROM t GROUP BY k, x ORDER BY SUM(x) DESC");
        assertEquals(List.of("k", "x"), t.schema().names());
        assertEquals(List.of(row("k", "b", "x", 10L), row("k", "a", "x", 3L), row("k", "a", "x", 1L)), t.rows());
    }

    @Test
    void testORDERBYAnAggregateExpression() {
        expressions();
        assertEquals(List.of(row("k", "b"), row("k", "a")), run("SELECT k FROM t GROUP BY k ORDER BY SUM(x) * -1"));
    }

    @Test
    void testORDERBYCOUNTAndAGroupKeyTogether() {
        expressions();
        assertEquals(List.of(row("k", "b"), row("k", "a")), run("SELECT k FROM t GROUP BY k ORDER BY COUNT(*), k"));
    }

    // aggregates over a decimal column

    @Test
    void testORDERBYAnAggregateWithDISTINCTFailsLoud() {
        expressions();
        failsWith(engine.execute("SELECT DISTINCT k FROM t GROUP BY k ORDER BY SUM(x)"), Kind.UNSUPPORTED,
                "ORDER BY s");
    }

    /**
     * A decimal(10, {@code scale}) column {@code v} of table {@code d} holding {@code values} unscaled.
     */
    private void register(final List<Long> values, final int scale) {
        final var data = values.stream().map(value -> value == null ? null : big(value)).toList();
        ok(engine.register("d", ok(Table.of("d", List.of(ok(ListColumn.of("v", DataType.DECIMAL, data, true))),
                new Schema(List.of(new Field("v", DataType.DECIMAL, true, Map.of(), null, List.of(), 10, scale,
                        null)))))));
    }

    private Object one(final String sql) {
        final var rows = run(sql);
        assertEquals(1, rows.size());
        return rows.getFirst().get("r");
    }

    @Test
    void testSUMKeepsTheValueAndTheScale() {
        register(List.of(150L, 250L), 2); // 1.50 + 2.50 = 4.00
        final var t = query("SELECT SUM(v) AS r FROM d");
        final var field = t.schema().field("r").orElseThrow();
        assertEquals(DataType.DECIMAL, field.type());
        assertEquals(2, field.scale(), "summing unscaled keeps it");
        assertEquals(decimal(400, 2), t.rows().getFirst().get("r"));
        assertEquals("4.00", t.rows().getFirst().get("r").toString());
    }

    @Test
    void testAVGScalesBackDownBeforeDividing() {
        // Unscaled 150+250 = 400; the average is 2.00, NOT 200.
        register(List.of(150L, 250L), 2);
        assertEquals(2.0, one("SELECT AVG(v) AS r FROM d"));
    }

    /**
     * AVG of a DECIMAL divides its exact sum once, by the count and the scale together, as DuckDB does: three rows
     * of 100.1 average 100.1, not 100.10000000000001, in a global aggregate, a GROUP BY, a whole window partition and
     * a moving frame (spilled in WindowSpillTests).
     */
    @Test
    void testAVGOfADECIMALDividesItsExactSumOnce() {
        register(List.of(1001L, 1001L, 1001L), 1);
        assertEquals(100.1, one("SELECT AVG(v) AS r FROM d"));
        assertEquals(100.1, one("SELECT AVG(DISTINCT v) + 0 * COUNT(*) AS r FROM d"));
        assertEquals(List.of(List.of(100.1)), JoinTests.values(engine, "SELECT AVG(v) FROM d GROUP BY v % 1"));
        assertEquals(List.of(List.of(100.1), List.of(100.1), List.of(100.1)), JoinTests.values(engine,
                "SELECT AVG(v) OVER () FROM d"));
        final var moving = "SELECT AVG(v) OVER (ORDER BY v ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM d";
        assertEquals(List.of(List.of(100.1), List.of(100.1), List.of(100.1)), JoinTests.values(engine, moving));
    }

    /**
     * A column named as the planner once named its own ({@code __agg$0}, {@code __d$0}, {@code group0}, {@code __g0})
     * answers beside an aggregate, a DISTINCT aggregate, an expression key and a grouping set: every name the planner
     * makes starts with a NUL, which no query can write.
     */
    @Test
    void testAColumnNamedAsThePlannersOwnAnswers() {
        final var from = " FROM (VALUES (1, 2), (1, 3)) v(\"__agg$0\", x)";
        assertEquals("[[1, 5]]", JoinTests.values(engine, "SELECT \"__agg$0\", SUM(x)" + from
                + " GROUP BY \"__agg$0\"").toString());
        assertEquals("[[1, 2]]", JoinTests.values(engine,
                "SELECT \"__d$0\", COUNT(DISTINCT x) FROM (VALUES (1, 2), (1, 3)) v(\"__d$0\", x) GROUP BY \"__d$0\"")
                .toString());
        assertEquals("[[1, 0, 2]]", JoinTests.values(engine,
                "SELECT group0, x % 2 AS m, COUNT(*) FROM (VALUES (1, 2), (1, 4)) v(group0, x) GROUP BY x % 2, group0")
                .toString());
        assertEquals("[[1, 5], [null, 5]]", JoinTests.values(engine,
                "SELECT \"__g0\", SUM(x) FROM (VALUES (1, 2), (1, 3)) v(\"__g0\", x) GROUP BY ROLLUP (\"__g0\") "
                        + "ORDER BY \"__g0\" NULLS LAST")
                .toString());
    }

    @Test
    void testSUMStaysExactPast263() {
        register(List.of(8000000000000000000L, 8000000000000000000L, 8000000000000000000L), 0);
        assertEquals(new Decimal(new BigInteger("24000000000000000000"), 0), one("SELECT SUM(v) AS r FROM d"));
    }

    @Test
    void testNullsAreSkippedNotCounted() {
        register(Arrays.asList(150L, null, 250L), 2);
        assertEquals(decimal(400, 2), one("SELECT SUM(v) AS r FROM d"));
        assertEquals(2.0, one("SELECT AVG(v) AS r FROM d")); // 2 rows, not 3
    }

    @Test
    void testAnAllNULLDecimalColumnAggregatesToNULL() {
        register(Arrays.asList(null, null), 2);
        assertNull(one("SELECT SUM(v) AS r FROM d"));
        assertNull(one("SELECT AVG(v) AS r FROM d"));
    }

    @Test
    void testMINMAXStillWorkTheyAlwaysDid() {
        register(List.of(150L, 250L), 2);
        assertEquals(decimal(150, 2), one("SELECT MIN(v) AS r FROM d"));
        assertEquals(decimal(250, 2), one("SELECT MAX(v) AS r FROM d"));
        assertEquals(2, query("SELECT MIN(v) AS r FROM d").schema().fields().getFirst().scale());
    }

    @Test
    void testSUMOverANonNumericColumnFailsLoud() {
        ok(engine.register("s", ok(Table.of("s", List.of(ok(StringColumn.of("v", List.of("a", "b"), false))),
                new Schema(List.of(Field.of("v", DataType.STRING)))))));
        failsWith(engine.execute("SELECT SUM(v) AS r FROM s"), Kind.INVALID);
    }

    // Argument types and FILTER are checked when the query is bound.
    @Test
    void testArgumentTypesRANGEOffsetsAndFILTERCheckedWhenBound() {
        semantics();
        final String[][] cases = {{"SELECT sum(s) FROM t WHERE false", "SUM takes a number"},
                {"SELECT avg(s) FROM t", "AVG takes a number"},
                {"SELECT max(x) FILTER (WHERE 1) FROM t", "A FILTER condition"}};
        for (final var each : cases) {
            failsWith(engine.execute(each[0]), Kind.INVALID, each[1]);
        }
        // A boolean sums its TRUEs.
        assertEquals(decimal(3), one("SELECT sum(x > 2) AS r FROM t"));
    }

    @Test
    void testDISTINCTInEveryAggregateGroupedOrNot() {
        semantics();
        assertEquals(List.of(List.of("a,b,c")), JoinTests.values(engine, "SELECT string_agg(DISTINCT s, ',' ORDER BY "
                + "s) FROM t"));
        final var row = JoinTests.values(engine, "SELECT product(DISTINCT x), var_pop(DISTINCT x), "
                + "quantile_cont(DISTINCT x, 0.25) FROM t").getFirst();
        assertEquals(30.0, row.getFirst());
        assertEquals(14.8889, (Double) row.get(1), 1e-4);
        assertEquals(2.0, row.get(2));
        assertEquals(List.of(List.of(1L, 10.0, "a,b"), List.of(2L, 3.0, "c")), JoinTests.values(engine,
                "SELECT g, product(DISTINCT x), string_agg(DISTINCT s, ',' ORDER BY s) FROM t GROUP BY g ORDER BY g"));
    }

    @Test
    void testMEDIANAndQUANTILECONTInterpolateTemporalValues() {
        semantics();
        assertEquals(List.of(List.of(Instant.parse("2024-01-02T12:00:00Z"), Instant.parse("2024-01-01T18:00:00Z"),
                Instant.parse("2024-01-01T00:00:00Z"))), JoinTests.values(engine,
                        "SELECT median(x), "
                                + "quantile_cont(x, 0.25), quantile_disc(x, 0.5) FROM (VALUES (DATE '2024-01-01'), "
                                + "(DATE '2024-01-04')) v(x)"));
        assertEquals(List.of(List.of(Instant.parse("2024-01-01T12:00:00.500Z"))), JoinTests.values(engine,
                "SELECT median(x) FROM (VALUES (TIMESTAMP '2024-01-01 00:00:00'), (TIMESTAMP '2024-01-02 00:00:01')) "
                        + "v(x)"));
        assertEquals(List.of(List.of(Duration.ofMinutes(90))), JoinTests.values(engine, "SELECT median(x) FROM "
                + "(VALUES (TIME '01:00:00'), (TIME '02:00:00')) v(x)"));
        // MEDIAN of text stays discrete; QUANTILE_CONT of text is an error.
        assertEquals(List.of(List.of("a")), JoinTests.values(engine, "SELECT median(s) FROM t"));
        failsWith(engine.execute("SELECT quantile_cont(s, 0.5) FROM t"), Kind.INVALID, "QUANTILE_CONT takes");
    }

    // The temporal quantiles' types, and a microsecond interpolated half away from zero.
    @Test
    void testTheTemporalQuantilesTypesAndRounding() {
        final var table = query("SELECT median(x) AS m, quantile_disc(x, 0.5) AS d FROM (VALUES (DATE '2024-01-01'), "
                + "(DATE '2024-01-04')) v(x)");
        assertEquals(List.of(DataType.TIMESTAMP, DataType.DATE), table.schema().fields().stream().map(Field::type)
                .toList());
        assertEquals(List.of(List.of(Instant.parse("2024-01-01T00:00:00.000002Z"))), JoinTests.values(engine,
                "SELECT median(x) FROM (VALUES (CAST('2024-01-01 00:00:00.000001' AS TIMESTAMP)), "
                        + "(CAST('2024-01-01 00:00:00.000002' AS TIMESTAMP))) v(x)"));
        assertEquals(List.of(List.of(Instant.parse("1969-12-31T23:59:59.999999Z"))), JoinTests.values(engine,
                "SELECT median(x) FROM (VALUES (CAST('1969-12-31 23:59:59.999999' AS TIMESTAMP)), "
                        + "(CAST('1969-12-31 23:59:59.999998' AS TIMESTAMP))) v(x)"));
    }

    /**
     * Registers the table {@code t} of a group, a value and a string, with repeated values.
     */
    private void semantics() {
        ok(engine.register("t", semantic()));
    }

    // SUM of a boolean counts its TRUEs, as DuckDB does; AVG of one stays INVALID, as no reference engine averages a
    // boolean.

    @Test
    void testSUMOfABooleanCountsTheTRUEs() {
        semantics();
        final var table = query("SELECT sum(x > 2) AS a, sum(x > 100) AS b, sum(DISTINCT x > 2) AS c, "
                + "sum(CAST(NULL AS BOOLEAN)) AS d FROM t");
        assertEquals(Arrays.asList(decimal(3), decimal(0), decimal(1), null), new ArrayList<>(table.row(0).values()));
        final var a = table.schema().fields().getFirst();
        assertEquals(List.of(DataType.DECIMAL, 38, 0), Arrays.asList(a.type(), a.precision(), a.scale()));
        assertEquals(Map.of(1L, decimal(1), 2L, decimal(2)), by("SELECT g, SUM(x > 2) AS s FROM t GROUP BY g", "g",
                "s"));
    }

    @Test
    void testSUMOfABooleanIsTheSameSpilled() {
        try (var spilled = ok(SQLEngine.open(EngineOptions.builder().threshold(1).build()))) {
            ok(spilled.register("t", semantic()));
            assertEquals(Map.of(1L, decimal(1), 2L, decimal(2)), JoinTests.values(spilled,
                    "SELECT g, SUM(x > 2) AS s FROM t GROUP BY g").stream().collect(HashMap::new,
                            (map, each) -> map.put(each.getFirst(), each.get(1)), Map::putAll));
        }
    }

    @Test
    void testAVGOfABooleanIsInvalid() {
        semantics();
        assertEquals("AVG takes a number, not boolean",
                failsWith(engine.execute("SELECT AVG(x > 2) FROM t"), Kind.INVALID).message());
        assertEquals("SUM takes a number, not string",
                failsWith(engine.execute("SELECT SUM(s) FROM t"), Kind.INVALID).message());
    }

    @Test
    void testAnIntegerSUMIsUnchanged() {
        ok(engine.register("i", ok(Table.of("i", List.of(ok(IntegerColumn.of("v", DataType.INT64, List.of(1L, 2L, 3L),
                false))), new Schema(List.of(Field.of("v", DataType.INT64)))))));
        assertEquals(decimal(6), one("SELECT SUM(v) AS r FROM i"));
    }

    /**
     * Several DISTINCT aggregates keep a decimal argument's scale. A NULL slot takes the type of the lane that fills
     * it, giving standard SQL's and DuckDB's values.
     */
    @Test
    void testSeveralDISTINCTAggregatesKeepTheDecimalScale() {
        register(List.of(15L, 35L, 20L), 1); // 1.5, 3.5, 2.0
        final var result = query("SELECT COUNT(DISTINCT v) AS c, SUM(v) AS s, MIN(DISTINCT v) AS m, AVG(v) AS a "
                + "FROM d");
        final var row = result.rows().getFirst();
        assertEquals(3L, row.get("c"));
        assertEquals(decimal(70, 1), row.get("s"));
        assertEquals(decimal(15, 1), row.get("m"));
        assertEquals(7.0 / 3, (Double) row.get("a"), 1e-9);
        assertEquals(1, result.schema().field("m").orElseThrow().scale());
    }

    // DISTINCT aggregates over by-identity values

    private void table(final String name, final List<String> groups, final String column, final DataType type,
            final List<?> values) {
        final var data = type == DataType.BINARY ? ok(ListColumn.of(column, type, values, false))
                : ok(IntegerColumn.of(column, type, values.stream().map(Long.class::cast).toList(), false));
        ok(engine.register(name, ok(Table.of(name, List.of(ok(StringColumn.of("g", groups, false)), data),
                new Schema(List.of(Field.of("g", DataType.STRING, false), Field.of(column, type, false)))))));
    }

    @Test
    void testCOUNTDISTINCTBinaryCountsByContentNotIdentity() {
        // 100 rows in one group whose `v` is the same 4 bytes each time, a separate array per row.
        final var blobs = new ArrayList<byte[]>();
        for (var i = 0; i < 100; i++) {
            blobs.add(new byte[]{1, 2, 3, 4});
        }
        table("b", Collections.nCopies(100, "k"), "v", DataType.BINARY, blobs);
        final var rows = run("SELECT LOWER(g) AS k, COUNT(DISTINCT v) AS n, COUNT(*) AS c FROM b GROUP BY LOWER(g)");
        assertEquals(1, rows.size());
        assertEquals(100L, rows.getFirst().get("c"));
        assertEquals(1L, rows.getFirst().get("n"), "100 identical blobs are ONE distinct value");
    }

    @Test
    void testGenuinelyDistinctBlobsStillCountSeparately() {
        final var blobs = new ArrayList<byte[]>();
        for (var i = 0; i < 6; i++) {
            blobs.add(new byte[]{(byte) (i % 3)});
        }
        table("b2", Collections.nCopies(6, "k"), "v", DataType.BINARY, blobs);
        assertEquals(3L, one("SELECT LOWER(g) AS k, COUNT(DISTINCT v) AS r FROM b2 GROUP BY LOWER(g)"));
    }

    private Map<Object, Object> by(final String sql, final String key, final String value) {
        final var out = new HashMap<Object, Object>();
        for (final var row : run(sql)) {
            out.put(row.get(key), row.get(value));
        }
        return out;
    }

    @Test
    void testGROUPBYAnExpressionWithAnAllDISTINCTAggregateWorks() {
        table("e", List.of("a", "a", "b", "b"), "v", DataType.INT64, List.of(1L, 1L, 2L, 3L));
        assertEquals(Map.of("a", 1L, "b", 2L),
                by("SELECT LOWER(g) AS k, COUNT(DISTINCT v) AS n FROM e GROUP BY LOWER(g)", "k", "n"));
    }

    @Test
    void testTheSameShapeWithSUMDISTINCTWorks() {
        table("e2", List.of("a", "a", "b"), "v", DataType.INT64, List.of(5L, 5L, 7L));
        assertEquals(Map.of("a", decimal(5), "b", decimal(7)),
                by("SELECT LOWER(g) AS k, SUM(DISTINCT v) AS s FROM e2 GROUP BY LOWER(g)", "k", "s"));
    }

    @Test
    void testAPlainColumnGroupKeyStillWorks() {
        table("e3", List.of("a", "a", "b"), "v", DataType.INT64, List.of(1L, 1L, 2L));
        assertEquals(Map.of("a", 1L, "b", 1L), by("SELECT g, COUNT(DISTINCT v) AS n FROM e3 GROUP BY g", "g", "n"));
    }

    @Test
    void testSUMAVGDISTINCTDedupByContentToo() {
        table("n", Collections.nCopies(4, "k"), "v", DataType.INT64, List.of(5L, 5L, 7L, 7L));
        assertEquals(decimal(12), one("SELECT LOWER(g) AS k, SUM(DISTINCT v) AS r FROM n GROUP BY LOWER(g)"));
    }

    // distinct bounding

    //   cat=A: x in {1,1,2}  y in {10,20,30}
    //   cat=B: x in {5,5}    y in {40,50}
    private void small() {
        ok(engine.register("t", ok(Table.of("t", List.of(
                ok(StringColumn.of("cat", List.of("A", "A", "A", "B", "B"), false)),
                ok(IntegerColumn.of("x", DataType.INT64, List.of(1L, 1L, 2L, 5L, 5L), false)),
                ok(IntegerColumn.of("y", DataType.INT64, List.of(10L, 20L, 30L, 40L, 50L), false)),
                // xn is entirely NULL for group A, set for group B.
                ok(IntegerColumn.of("xn", DataType.INT64, Arrays.asList(null, null, null, 7L, 7L), true))),
                new Schema(List.of(Field.of("cat", DataType.STRING, false), Field.of("x", DataType.INT64, false),
                        Field.of("y", DataType.INT64, false), Field.of("xn", DataType.INT64, true)))))));
    }

    private Map<String, List<Object>> categories(final String sql, final String... keys) {
        small();
        final var out = new HashMap<String, List<Object>>();
        for (final var row : run(sql)) {
            out.put(String.valueOf(row.get("cat")), Arrays.stream(keys).map(row::get).toList());
        }
        return out;
    }

    @Test
    void testMultipleDistinctColumnsTier2() {
        final var r = categories("SELECT cat, COUNT(DISTINCT x) AS dx, COUNT(DISTINCT y) AS dy FROM t GROUP BY cat",
                "dx", "dy");
        assertEquals(List.of(2L, 3L), r.get("A"));
        assertEquals(List.of(1L, 2L), r.get("B"));
    }

    @Test
    void testMixedDistinctNonDistinctInclCOUNTTier2() {
        final var r = categories("SELECT cat, COUNT(DISTINCT x) AS dx, SUM(y) AS sy, COUNT(*) AS n FROM t "
                + "GROUP BY cat", "dx", "sy", "n");
        assertEquals(List.of(2L, decimal(60), 3L), r.get("A"));
        assertEquals(List.of(1L, decimal(90), 2L), r.get("B"));
    }

    @Test
    void testMultipleDistinctAggregatesOverDifferentColumnsWSUM() {
        final var r = categories("SELECT cat, COUNT(DISTINCT x) AS dx, SUM(DISTINCT y) AS sy FROM t GROUP BY cat",
                "dx", "sy");
        assertEquals(List.of(2L, decimal(60)), r.get("A")); // distinct y = {10,20,30}
        assertEquals(List.of(1L, decimal(90)), r.get("B")); // distinct y = {40,50}
    }

    @Test
    void testGlobalNoGROUPBYMultiDistinct() {
        small();
        final var rows = run("SELECT COUNT(DISTINCT x) AS dx, COUNT(DISTINCT y) AS dy FROM t");
        assertEquals(List.of(row("dx", 3L, "dy", 5L)), rows); // {1,2,5}, {10,20,30,40,50}
    }

    @Test
    void testAllNULLDistinctGroupYieldsCOUNT0NotNULL() {
        small();
        final var r = new HashMap<String, Map<String, Object>>();
        for (final var row : run("SELECT cat, COUNT(DISTINCT xn) AS dx, COUNT(*) AS n FROM t GROUP BY cat")) {
            r.put(String.valueOf(row.get("cat")), row);
        }
        assertEquals(0L, r.get("A").get("dx")); // all NULL: 0 distinct
        assertEquals(3L, r.get("A").get("n"));
        assertEquals(1L, r.get("B").get("dx")); // {7}
    }

    @Test
    void testCOUNTDISTINCTExprIsCorrectTier1() {
        final var r = categories("SELECT cat, COUNT(DISTINCT x + 100) AS dx FROM t GROUP BY cat", "dx");
        assertEquals(List.of(2L), r.get("A")); // {101,102}
        assertEquals(List.of(1L), r.get("B")); // {105}
    }

    // nested aggregate hoisting

    private void grouped() {
        ok(engine.register("g", ok(Table.of("g", List.of(ok(StringColumn.of("k", List.of("a", "a", "b"), false)),
                ok(IntegerColumn.of("n", DataType.INT64, List.of(1L, 2L, 3L), false))),
                new Schema(List.of(Field.of("k", DataType.STRING, false), Field.of("n", DataType.INT64, false)))))));
    }

    @Test
    void testABareTopLevelAggregateStillWorks() {
        grouped();
        assertEquals(big(6), query("SELECT SUM(n) AS s FROM g").column("s").value().orElseThrow().values().getFirst());
    }

    @Test
    void testAnAggregateNestedInArithmeticIsHoisted() {
        grouped();
        assertEquals(big(7),
                query("SELECT SUM(n) + 1 AS s FROM g").column("s").value().orElseThrow().values().getFirst());
    }

    @Test
    void testANestedAggregateUnderGROUPBYIsHoisted() {
        grouped();
        // Both groups sum to 300, so their order does not matter.
        assertEquals(List.of(big(300), big(300)),
                query("SELECT k, SUM(n) * 100 AS s FROM g GROUP BY k").column("s").value().orElseThrow().values());
    }

    // aggregate output naming

    @Test
    void testDuplicateUnaliasedAggregatesGetDistinctNames() {
        ok(engine.register("t2", ok(Table.of("t2", List.of(ok(IntegerColumn.of("a", DataType.INT64, List.of(1L, 2L),
                false)), ok(IntegerColumn.of("b", DataType.INT64, List.of(3L, 4L), false))),
                new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("b", DataType.INT64, false)))))));
        assertEquals(2, new HashSet<>(query("SELECT COUNT(a), COUNT(b) FROM t2").schema().names()).size());
        final var m = query("SELECT MAX(a), MAX(b) FROM t2");
        assertEquals(List.of("MAX", "MAX_2"), m.schema().names());
        assertEquals(List.of(row("MAX", 2L, "MAX_2", 4L)), m.rows());
    }

    // binary columns

    @Test
    void testMINAndMAXCompareBytes() {
        ok(engine.register("b", ok(Table.of("b", List.of(ok(ListColumn.of("x", DataType.BINARY,
                Arrays.asList(new byte[]{2, 3}, new byte[]{1}, new byte[]{2}, null), true))),
                new Schema(List.of(Field.of("x", DataType.BINARY, true)))))));
        final var row = run("SELECT MIN(x) AS lo, MAX(x) AS hi FROM b").getFirst();
        assertArrayEquals(new byte[]{1}, (byte[]) row.get("lo"));
        assertArrayEquals(new byte[]{2, 3}, (byte[]) row.get("hi"));
    }

    // typing of keys, NULL literals and mixed comparisons

    @Test
    void testAnAggregateWithTheWrongNumberOfArgumentsIsAnError() {
        ok(engine.register("t", ok(Table.rows("t", List.of(row("a", 1L, "s", "x", "x", 12.34),
                row("a", 2L, "s", "y", "x", 5.0))))));
        for (final var sql : List.of("SELECT COUNT(a, s) FROM t", "SELECT SUM(a, a) FROM t", "SELECT MIN() FROM t")) {
            failsWith(engine.execute(sql), Kind.INVALID);
        }
        // The messages.
        failsWith(engine.execute("SELECT MIN() FROM t"), Kind.INVALID, "MIN takes 1 argument, not 0");
        failsWith(engine.execute("SELECT COUNT(a, s) FROM t"), Kind.INVALID, "COUNT takes 0 or 1 argument, not 2");
    }

    // The registry: result types and the aggregates the engine does not compute.

    private void mixed() {
        ok(engine.register("m", ok(Table.of("m", List.of(
                ok(StringColumn.of("k", Arrays.asList("a", "a", "a", "b", null), true)),
                ok(IntegerColumn.of("x", DataType.INT32, List.of(1L, 1L, 3L, 10L, 4L), false)),
                ok(FloatColumn.of("f", DataType.FLOAT64, Arrays.asList(1.5, 2.5, Double.NaN, Double.NaN, -0.0),
                        false)),
                ok(IntegerColumn.of("n", DataType.INT64, Arrays.asList(null, 2L, 3L, null, 5L), true))),
                new Schema(List.of(Field.of("k", DataType.STRING, true), Field.of("x", DataType.INT32, false),
                        Field.of("f", DataType.FLOAT64, false), Field.of("n", DataType.INT64, true)))))));
    }

    @Test
    void testEachAggregateHasItsTypeAndEveryOutputIsNullable() {
        mixed();
        final var t = query("SELECT COUNT(*), COUNT(n), SUM(x), SUM(f), AVG(x), MIN(x), MAX(k) FROM m");
        assertEquals(List.of("COUNT:int64", "COUNT_2:int64", "SUM:decimal", "SUM_4:float64", "AVG:float64",
                "MIN:int32", "MAX:string"),
                t.schema().fields().stream().map(field -> field.name() + ":"
                        + field.type()).toList());
        assertTrue(t.schema().fields().stream().allMatch(Field::nullable));
        assertEquals(38, t.schema().get(2).precision());
        final var row = t.rows().getFirst();
        assertEquals(List.of(5L, 3L, decimal(19), 3.8, 1L, "b"), List.of(row.get("COUNT"), row.get("COUNT_2"),
                row.get("SUM"), row.get("AVG"), row.get("MIN"), row.get("MAX")));
        assertTrue(Double.isNaN((Double) row.get("SUM_4")));
    }

    @Test
    void testDISTINCTBesidesAPlainAggregateDedupsItsOwnValues() {
        mixed();
        // x is 1, 1, 3, 10, 4: the distinct values sum to 18 and average 4.5.
        assertEquals(List.of(row("s", decimal(18), "a", 4.5, "c", 5L)),
                run("SELECT SUM(DISTINCT x) AS s, AVG(DISTINCT x) AS a, COUNT(*) AS c FROM m"));
    }

    @Test
    void testAGlobalAggregateOverNoRowsIsOneRow() {
        mixed();
        assertEquals(List.of(row("c", 0L, "s", null, "a", null, "lo", null)),
                run("SELECT COUNT(*) AS c, SUM(x) AS s, AVG(x) AS a, MIN(x) AS lo FROM m WHERE x > 100"));
        assertEquals(List.of(), run("SELECT k, COUNT(*) AS c FROM m WHERE x > 100 GROUP BY k"));
    }

    @Test
    void testGroupsKeepANullKeyAndGroupNaNWithNaN() {
        mixed();
        final var counts = by("SELECT k, COUNT(*) AS c FROM m GROUP BY k", "k", "c");
        assertEquals(3, counts.size());
        assertEquals(List.of(3L, 1L, 1L), Arrays.asList(counts.get("a"), counts.get("b"), counts.get(null)));
        final var floats = run("SELECT f, COUNT(*) AS c FROM m GROUP BY f");
        assertEquals(4, floats.size());
        assertTrue(floats.contains(row("f", Double.NaN, "c", 2L)));
        // NaN is one DISTINCT value, and -0.0 is 0.0.
        assertEquals(4L, one("SELECT COUNT(DISTINCT f) AS r FROM m"));
    }

    @Test
    void testAnAggregateTheEngineLacksIsAnUnknownFunction() {
        // An aggregate the engine lacks is an unknown function.
        mixed();
        failsWith(engine.execute("SELECT KURTOSIS(x) FROM m"), Kind.INVALID, "Unknown function: KURTOSIS");
    }

    @Test
    void testCOUNTWithNoArgumentCountsRows() {
        mixed();
        assertEquals(5L, one("SELECT COUNT() AS r FROM m"));
        failsWith(engine.execute("SELECT SUM(*) FROM m"), Kind.INVALID, "SUM takes 1 argument, not 0");
    }

    @Test
    void testAColumnNeitherGroupedNorAggregatedIsAnError() {
        mixed();
        failsWith(engine.execute("SELECT x FROM m GROUP BY k"), Kind.INVALID,
                "Column \"x\" must appear in the GROUP BY clause or be used in an aggregate function");
        failsWith(engine.execute("SELECT m.x FROM m GROUP BY k"), Kind.INVALID, "Column \"m.x\" must appear");
        failsWith(engine.execute("SELECT * FROM m HAVING COUNT(*) > 1"), Kind.UNSUPPORTED,
                "SELECT * with a global aggregate has no grouping columns");
        failsWith(engine.execute("SELECT x FROM m WHERE COUNT(*) > 1"), Kind.INVALID,
                "An aggregate function is not allowed in WHERE; use HAVING");
    }

    @Test
    void testANestedAggregateIsInvalid() {
        mixed();
        failsWith(engine.execute("SELECT SUM(SUM(x)) FROM m"), Kind.INVALID,
                "An aggregate cannot be nested inside another (SUM)");
        failsWith(engine.execute("SELECT COUNT(*) FROM m GROUP BY k HAVING SUM(SUM(x)) > 1"), Kind.INVALID,
                "cannot be nested");
    }

    // FILTER (WHERE ...): standard SQL; expected values are DuckDB's.

    @Test
    void testCOUNTFILTERCountsOnlyTheRowsWhereTheConditionIsTrue() {
        mixed();
        assertEquals(List.of(row("c", 3L, "a", 5L)),
                run("SELECT COUNT(*) FILTER (WHERE x > 1) AS c, COUNT(*) AS a FROM m")); // x is 1, 1, 3, 10, 4
        // A NULL condition drops the row, as FALSE does.
        assertEquals(2L, one("SELECT COUNT(*) FILTER (WHERE n > 2) AS r FROM m"));
    }

    @Test
    void testEveryAggregateTakesAFILTER() {
        mixed();
        assertEquals(List.of(row("c", 2L, "s", decimal(4), "a", 2.0, "lo", 1L, "hi", 3L)),
                run("SELECT COUNT(n) FILTER (WHERE k = 'a') AS c, SUM(x) FILTER (WHERE k = 'a' AND x > 1) "
                        + "+ 1 AS s, AVG(n) FILTER (WHERE n < 3) AS a, MIN(x) FILTER (WHERE n IS NULL) AS lo, "
                        + "MAX(x) FILTER (WHERE k = 'a') AS hi FROM m"));
    }

    @Test
    void testAFILTERAppliesBeforeDISTINCT() {
        mixed();
        // x is 1, 1, 3 in group a; the filter keeps 3 alone.
        assertEquals(Map.of("a", 1L, "b", 1L), by("SELECT k, COUNT(DISTINCT x) FILTER (WHERE x > 1) AS c FROM m "
                + "WHERE k IS NOT NULL GROUP BY k", "k", "c"));
        assertEquals(Map.of("a", decimal(3), "b", decimal(10)),
                by("SELECT k, SUM(DISTINCT x) FILTER (WHERE x > 1) AS s FROM m WHERE k IS NOT NULL GROUP BY k", "k",
                        "s"));
        // A filter that keeps no row of a group gives that group COUNT 0 and SUM NULL.
        final var none = by("SELECT k, COUNT(DISTINCT x) FILTER (WHERE x > 5) AS c FROM m WHERE k IS NOT NULL "
                + "GROUP BY k", "k", "c");
        assertEquals(Map.of("a", 0L, "b", 1L), none);
    }

    @Test
    void testAFILTERDistinguishesOtherwiseEqualAggregates() {
        mixed();
        assertEquals(List.of(row("a", 5L, "b", 3L)),
                run("SELECT COUNT(*) AS a, COUNT(*) FILTER (WHERE x > 1) AS b FROM m"));
        assertEquals(List.of(row("k", "a")),
                run("SELECT k FROM m GROUP BY k HAVING COUNT(*) FILTER (WHERE x = 1) > 1"));
    }

    @Test
    void testAFILTERWithANonBooleanConditionIsInvalid() {
        mixed();
        // A FILTER condition's type is checked when the query is bound.
        failsWith(engine.execute("SELECT COUNT(*) FILTER (WHERE x - 1) AS r FROM m"), Kind.INVALID,
                "A FILTER condition must be boolean, not int32; compare it (for example x <> 0)");
        failsWith(engine.execute("SELECT MAX(x) FILTER (WHERE 1) FROM m"), Kind.INVALID, "A FILTER condition");
        failsWith(engine.execute("SELECT MAX(x) FILTER (WHERE 'yes') FROM m"), Kind.INVALID,
                "A FILTER condition must be boolean, not string");
    }

    @Test
    void testFILTEROnANonAggregateIsInvalid() {
        mixed();
        failsWith(engine.execute("SELECT UPPER(k) FILTER (WHERE x > 1) FROM m"), Kind.INVALID,
                "FILTER (WHERE ...) applies only to an aggregate function, not UPPER");
        failsWith(engine.execute("SELECT COUNT(*) FILTER (WHERE SUM(x) > 1) FROM m"), Kind.INVALID,
                "not allowed in FILTER");
        failsWith(engine.execute("SELECT COUNT(*) FILTER (WHERE nope > 1) FROM m"), Kind.INVALID,
                "Unknown column: nope");
    }

    @Test
    void testCOUNTDISTINCTStarIsInvalid() {
        // Standard SQL has no COUNT(DISTINCT *).
        ok(engine.register("t", ok(Table.rows("t", List.of(row("k", 1L), row("k", 1L))))));
        failsWith(engine.execute("SELECT COUNT(DISTINCT *) FROM t"), Kind.INVALID,
                "COUNT(DISTINCT *) is not allowed: name the columns, as in COUNT(DISTINCT a)");
        assertEquals(2L, ok(engine.execute("SELECT COUNT(*) AS n FROM t")).row(0).get("n"));
    }
}
