package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The aggregates beyond COUNT, SUM, AVG, MIN and MAX: their answers, types, NULLs, DISTINCT, FILTER and messages.
 */
class AggregateFunctionsTests {

    private SQLEngine engine;

    private static Map<String, Object> row(final long id, final String name, final Long age, final Double d) {
        final var out = new LinkedHashMap<String, Object>();
        out.put("id", id);
        out.put("name", name);
        out.put("age", age);
        out.put("d", d);
        return out;
    }

    /**
     * A table of a group, a value and a string, with repeated values.
     */
    private static Table semantic() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var values : List.of(List.of(1L, 1L, "a"), List.of(1L, 1L, "a"), List.of(1L, 1L, "b"),
                List.of(1L, 10L, "a"), List.of(2L, 3L, "c"), List.of(2L, 3L, "c"))) {
            rows.add(Map.of("g", values.getFirst(), "x", values.get(1), "s", values.get(2)));
        }
        return ok(Table.rows("s", rows));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.rows("t", List.of(row(1L, "b", 30L, 1.5), row(2L, "a", 9L, 2.5),
                row(3L, "a", 29L, null), row(4L, null, null, 4.0))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The one row of {@code SELECT select FROM from}, a decimal as its text.
     */
    private List<Object> row(final String select, final String from) {
        final var rows = JoinTests.values(engine, "SELECT " + select + " FROM " + from);
        assertEquals(1, rows.size(), select);
        return rows.getFirst().stream().map(value -> value instanceof Decimal ? (Object) value.toString() : value)
                .toList();
    }

    private List<Object> row(final String select) {
        return row(select, "t");
    }

    /**
     * Each output column's type, as written in a schema.
     */
    private List<String> types(final String select, final String from) {
        final var out = new ArrayList<String>();
        for (final Field field : ok(engine.execute("SELECT " + select + " FROM " + from)).schema().fields()) {
            out.add(field.type().label() + (field.precision() == null ? "" : "(" + field.precision() + ","
                    + field.scale() + ")"));
        }
        return out;
    }

    @Test
    void testSTRINGAGGItsORDERBYGROUPCONCATAndLISTAGG() {
        assertEquals(List.of("b,a,a", "b-a-a", "b,a,a", "b,a,a", "b|a|a", "a,a,b"),
                row("STRING_AGG(name, ','), STRING_AGG(name, '-' ORDER BY name DESC), STRING_AGG(name), "
                        + "GROUP_CONCAT(name), LISTAGG(name, '|'), STRING_AGG(name, ',' ORDER BY id DESC)"));
    }

    @Test
    void testSTDDEVVARIANCEAndTheirPopulationForms() {
        final var values = row("STDDEV(age), STDDEV_POP(age), VARIANCE(age), VAR_POP(age), VARIANCE(id)");
        final var expected = List.of(11.846237095944574, 9.672412085697939, 140.33333333333331, 93.55555555555554,
                1.6666666666666667);
        for (var i = 0; i < expected.size(); i++) {
            assertEquals(expected.get(i), (Double) values.get(i), 1e-9);
        }
        assertEquals(Collections.singletonList((Object) null), row("STDDEV(age)", "t WHERE id = 1"));
    }

    @Test
    void testMEDIANTheQuantilesAndMODE() {
        assertEquals(List.of(29.0, 2.5, "a", 19.0, 9L, 29L, "a", 30L),
                row("MEDIAN(age), MEDIAN(d), MEDIAN(name), QUANTILE_CONT(age, 0.25), QUANTILE_DISC(age, 0.25), "
                        + "QUANTILE_DISC(age, 0.5), MODE(name), MODE(age)"));
        assertEquals(Collections.singletonList((Object) null), row("MEDIAN(age)", "t WHERE false"));
        // Of a decimal, a decimal at its scale.
        assertEquals(List.of("2.5"), row("MEDIAN(x)", "(VALUES (1.5), (2.5), (4.0)) v(x)"));
        assertEquals(List.of(2L), row("MODE(x)", "(VALUES (2), (1), (1), (2)) v(x)"));
        failsWith(engine.execute("SELECT QUANTILE_CONT(age, 2) FROM t"), Kind.INVALID, "between 0 and 1");
    }

    @Test
    void testFIRSTANYVALUEARGMINARGMAXAndTheTruthAggregates() {
        assertEquals(List.of("b", "b", "b", "a", 4L, true, false, 2L, 7830.0, 2L, "3"),
                row("FIRST(name), ANY_VALUE(name), ARG_MAX(name, age), ARG_MIN(name, age), ARG_MAX(id, d), "
                        + "BOOL_AND(age > 5), BOOL_OR(age > 50), COUNT_IF(age > 20), PRODUCT(age), "
                        + "APPROX_COUNT_DISTINCT(name), SUM(age > 5)"));
        assertEquals(Arrays.asList(null, 1L), row("FIRST(x), ANY_VALUE(x)", "(VALUES (NULL), (1)) v(x)"));
        assertEquals(List.of("b"), row("FIRST(name ORDER BY age DESC)"));
    }

    @Test
    void testPerGroupAndTwoCallsApart() {
        final var result = ok(engine.execute("SELECT name, STRING_AGG(CAST(id AS VARCHAR), ',' ORDER BY id) AS i, "
                + "STRING_AGG(CAST(id AS VARCHAR), ';' ORDER BY id) AS j, MEDIAN(age) AS m FROM t GROUP BY name "
                + "ORDER BY name"));
        final var expected = new ArrayList<Map<String, Object>>();
        for (final var values : List.of(Arrays.asList("a", "2,3", "2;3", 19.0), Arrays.asList("b", "1", "1", 30.0),
                Arrays.asList(null, "4", "4", null))) {
            final var each = new LinkedHashMap<String, Object>();
            for (var i = 0; i < values.size(); i++) {
                each.put(List.of("name", "i", "j", "m").get(i), values.get(i));
            }
            expected.add(each);
        }
        assertEquals(expected, result.rows());
    }

    @Test
    void testAHeldAggregatePastTheBudgetIsKindLimit() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 50; i++) {
            rows.add(Map.of("x", i));
        }
        try (var small = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(10L).build()))) {
            ok(small.register("n", ok(Table.rows("n", rows))));
            for (final var call : List.of("MEDIAN(x)", "STRING_AGG(CAST(x AS VARCHAR), ',')")) {
                failsWith(small.execute("SELECT " + call + " FROM n"), Kind.LIMIT, "An aggregate holds more than");
            }
        }
    }

    @Test
    void testTheOtherAggregatesTypesAndNULLs() {
        assertEquals(List.of("string", "int64", "float64", "int64", "boolean", "int64", "float64"),
                types("STRING_AGG(id), FIRST(age), PRODUCT(age), COUNT_IF(age > 1), BOOL_AND(age > 1), "
                        + "APPROX_COUNT_DISTINCT(age), ARG_MIN(d, name)", "t"));
        assertEquals(Arrays.asList(null, null, null, 0L, null, null, null), row("BOOL_AND(NULL), BOOL_OR(NULL), "
                + "PRODUCT(NULL), COUNT_IF(NULL), STRING_AGG(NULL), FIRST(NULL), ARG_MAX(NULL, NULL)"));
        assertEquals(Arrays.asList(0L, null, null, null), row("COUNT_IF(age > 5), PRODUCT(age), STRING_AGG(name), "
                + "BOOL_AND(age > 5)", "t WHERE false"));
        // COUNT_IF counts the TRUEs, whatever the argument's type.
        assertEquals(List.of(0L, 0L), row("COUNT_IF(age), COUNT_IF(name)"));
        assertEquals(List.of(3.0, Double.POSITIVE_INFINITY), row("PRODUCT(x), PRODUCT(y)",
                "(VALUES (1.5, 1e200), (2.0, 1e200)) v(x, y)"));
        assertEquals(List.of(2L), row("APPROX_COUNT_DISTINCT(x)", "(VALUES (1), (NULL), (1), (2)) v(x)"));
    }

    @Test
    void testSTRINGAGGTextsAndSeparators() {
        assertEquals(List.of("1,2,3,4", "1.5;2.5;4.0"), row("STRING_AGG(id, ','), STRING_AGG(d, ';')"));
        assertEquals(List.of("1.50,1.50"), row("STRING_AGG(x)", "(VALUES (CAST(1.50 AS DECIMAL(5,2))), "
                + "(CAST(1.50 AS DECIMAL(5,2)))) v(x)"));
        assertEquals(List.of("2024-01-01 10:00:00,2024-01-01 10:00:00.5"), row("STRING_AGG(x)",
                "(VALUES (TIMESTAMP '2024-01-01 10:00:00'), (TIMESTAMP '2024-01-01 10:00:00.5')) v(x)"));
        assertEquals(List.of("1.5,2.0"), row("STRING_AGG(x)", "(VALUES (CAST(1.5 AS DOUBLE)), (CAST(2 AS DOUBLE))) "
                + "v(x)"));
        // A NULL separator leaves its row out; a separator that is not text is its text.
        assertEquals(Arrays.asList(null, "b+a", "b2a3a"), row("STRING_AGG(name, NULL), STRING_AGG(name, CASE WHEN "
                + "id = 2 THEN NULL ELSE '+' END), STRING_AGG(name, id)"));
    }

    @Test
    void testTheORDERBYInsideACall() {
        // NULLs last in either direction unless NULLS FIRST; ANY_VALUE still skips them.
        assertEquals(List.of("a"), row("FIRST(name ORDER BY age)"));
        assertEquals(Arrays.asList(null, "a", null), row("FIRST(name ORDER BY age NULLS FIRST), ANY_VALUE(name "
                + "ORDER BY age NULLS FIRST), FIRST(age ORDER BY name DESC NULLS FIRST)"));
        // A stable sort: equal keys keep their rows' order.
        assertEquals(List.of("b,a,a", "a,a,b"), row("STRING_AGG(name ORDER BY age IS NULL), STRING_AGG(name "
                + "ORDER BY name)"));
        // An aggregate the order does not change reads it as none.
        assertEquals(List.of("68", 29.0, "b"), row("SUM(age ORDER BY id), MEDIAN(age ORDER BY id), "
                + "ARG_MAX(name, age ORDER BY id)"));
        assertEquals(List.of(4L), row("COUNT(* ORDER BY id)"));
        // A key is bound as any column is, regardless of case.
        assertEquals(List.of("a,a,b"), row("STRING_AGG(name ORDER BY ID DESC)"));
        failsWith(engine.execute("SELECT UPPER(name ORDER BY id) FROM t"), Kind.INVALID, "ORDER BY inside a call "
                + "applies to an aggregate function, not UPPER");
        failsWith(engine.execute("SELECT STRING_AGG(name ORDER BY SUM(id)) FROM t"), Kind.INVALID,
                "An aggregate cannot be nested inside another (STRING_AGG)");
    }

    @Test
    void testTwoCallsApartByTheirOrderAndAHAVINGThatRepeatsOne() {
        ok(engine.register("s", semantic()));
        assertEquals(List.of("a,a,b,c,c,a", "a,c,c,a,a,b", "a;a;b;c;c;a"), row("STRING_AGG(s ORDER BY x), "
                + "STRING_AGG(s ORDER BY x DESC), STRING_AGG(s, ';' ORDER BY x)", "s"));
        assertEquals(List.of(List.of(1L, "a,a,b,a", "a"), List.of(2L, "c,c", "c")), JoinTests.values(engine,
                "SELECT g, STRING_AGG(s ORDER BY x), FIRST(s ORDER BY x DESC) FROM s GROUP BY g "
                        + "HAVING STRING_AGG(s ORDER BY x) <> 'x' ORDER BY g"));
        // Of two as great, the first.
        assertEquals(List.of(1L, 3L, "c"), row("ARG_MIN(x, s), ARG_MAX(x, s), ARG_MAX(s, g)", "s"));
        assertEquals(List.of("a", "a"), row("FIRST(s ORDER BY x), ANY_VALUE(s ORDER BY x)", "s"));
        assertEquals(List.of("a,a,a,b,c,c", "c,c,b,a,a,a"), row("STRING_AGG(s ORDER BY s), STRING_AGG(s ORDER BY s "
                + "DESC)", "s"));
    }

    @Test
    void testTheOtherAggregatesDISTINCT() {
        ok(engine.register("s", semantic()));
        assertEquals(List.of("a,b,c", "a", "c", 1L, true, 3L), row("STRING_AGG(DISTINCT s), FIRST(DISTINCT s), "
                + "ARG_MAX(DISTINCT s, x), COUNT_IF(DISTINCT x > 1), BOOL_OR(DISTINCT x > 5), "
                + "APPROX_COUNT_DISTINCT(DISTINCT s)", "s"));
        assertEquals(List.of("a", 6L), row("FIRST(DISTINCT s), COUNT(x)", "s"));
    }

    /**
     * FIRST under a FILTER takes the first row the filter keeps, an aggregate of two arguments takes a FILTER, and
     * FIRST beside a DISTINCT takes its own first value, each as DuckDB answers.
     */
    @Test
    void testFIRSTUnderAFILTERAndBesideADISTINCT() {
        ok(engine.register("s", semantic()));
        assertEquals(List.of("a,a,b,a", "a", "a", "c", 1L), row("STRING_AGG(s, ',') FILTER (WHERE g = 1), "
                + "FIRST(s) FILTER (WHERE x > 1), ANY_VALUE(s) FILTER (WHERE x > 1), ARG_MAX(s, x) FILTER "
                + "(WHERE g = 2), COUNT_IF(x > 1) FILTER (WHERE g = 1)", "s"));
        assertEquals(List.of("a", 3L), row("FIRST(s), COUNT(DISTINCT x)", "s"));
        assertEquals(List.of(List.of(1L, "a", 2L), List.of(2L, "c", 1L)), JoinTests.values(engine,
                "SELECT g, FIRST(s), COUNT(DISTINCT x) FROM s GROUP BY g ORDER BY g"));
    }

    @Test
    void testTheOtherAggregatesMessages() {
        for (final var refused : List.of(
                List.of("BOOL_AND(age) FROM t", "BOOL_AND takes a boolean, not int64"),
                List.of("BOOL_OR(name) FROM t", "BOOL_OR takes a boolean, not string"),
                List.of("PRODUCT(name) FROM t", "PRODUCT takes a number, not string"),
                List.of("ARG_MAX(name) FROM t", "ARG_MAX takes 2 arguments, not 1"),
                List.of("ARG_MIN(name, age, id) FROM t", "ARG_MIN takes 2 arguments, not 3"),
                List.of("STRING_AGG() FROM t", "STRING_AGG takes 1 or 2 arguments, not 0"),
                List.of("STRING_AGG(name, ',', 'x') FROM t", "STRING_AGG takes 1 or 2 arguments, not 3"))) {
            failsWith(engine.execute("SELECT " + refused.getFirst()), Kind.INVALID, refused.get(1));
        }
    }

    @Test
    void testTheSampleAndPopulationNamesAndQUANTILE() {
        assertEquals(List.of(1.6666666666666667, 1.2583057392117918, 29L),
                row("VAR_SAMP(id), STDDEV_SAMP(d), QUANTILE(age, 0.5)"));
        // Welford's update gives these last digits.
        assertEquals(List.of(1.0999999999999999, 0.8066666666666663),
                row("STDDEV(x), VAR_POP(x)", "(VALUES (1.1), (2.2), (3.3)) v(x)"));
    }

    @Test
    void testTheTypes() {
        assertEquals(List.of("float64", "float64", "string", "float64", "int64", "int64", "string", "int64"),
                types("MEDIAN(age), MEDIAN(d), MEDIAN(name), QUANTILE_CONT(age, 0.25), QUANTILE_DISC(age, 0.25), "
                        + "QUANTILE(age, 0.5), MODE(name), MODE(age)", "t"));
        assertEquals(List.of("float64", "null", "null", "null"),
                types("STDDEV(NULL), MEDIAN(NULL), MODE(NULL), QUANTILE_CONT(NULL, 0.5)", "t"));
        assertEquals(List.of("decimal(2,1)", "decimal(2,1)", "decimal(2,1)"),
                types("MEDIAN(x), QUANTILE_CONT(x, 0.5), QUANTILE_DISC(x, 0.5)", "(VALUES (1.5), (2.5)) v(x)"));
        assertEquals(List.of("boolean", "boolean"), types("MEDIAN(age > 3), MODE(age > 3)", "t"));
    }

    @Test
    void testADecimalMedianRoundsHalfAwayFromZeroAtItsScale() {
        assertEquals(List.of("2.0", "2.0", "1.5"),
                row("MEDIAN(x), QUANTILE_CONT(x, 0.5), QUANTILE_DISC(x, 0.5)", "(VALUES (1.5), (2.5)) v(x)"));
        assertEquals(List.of("1.88"), row("MEDIAN(x)",
                "(VALUES (CAST(1.25 AS DECIMAL(10,2))), (CAST(2.5 AS DECIMAL(10,2)))) v(x)"));
        assertEquals(List.of("-1.88"), row("MEDIAN(x)",
                "(VALUES (CAST(-1.25 AS DECIMAL(10,2))), (CAST(-2.5 AS DECIMAL(10,2)))) v(x)"));
        // Interpolated as doubles: 1.005 is a little below its half.
        assertEquals(List.of("1.00"), row("MEDIAN(x)",
                "(VALUES (CAST(1.00 AS DECIMAL(10,2))), (CAST(1.01 AS DECIMAL(10,2)))) v(x)"));
    }

    @Test
    void testTheQuantilesAtTheirEnds() {
        assertEquals(List.of(2L, 4L, 1L, 4.0), row("QUANTILE_DISC(x, 0.5), QUANTILE_DISC(x, 1), QUANTILE_DISC(x, 0), "
                + "QUANTILE_CONT(x, 1)", "(VALUES (3), (1), (2), (4)) v(x)"));
        // NaN orders last, and interpolating with it is NaN.
        assertEquals(List.of(Double.NaN), row("MEDIAN(x)", "(VALUES (CAST('NaN' AS DOUBLE)), (1.0), (2.0)) v(x)"));
        assertEquals(List.of(Double.NaN), row("MODE(x)",
                "(VALUES (CAST('NaN' AS DOUBLE)), (CAST('NaN' AS DOUBLE)), (1.0)) v(x)"));
        // A fraction read from each row: the first row's.
        assertEquals(List.of(21.0), row("QUANTILE_CONT(age, age / 100.0)"));
        assertEquals(List.of(13.0), row("QUANTILE_CONT(age, id / 10.0)"));
        assertEquals(List.of(1.5), row("QUANTILE_CONT(x, CAST(0.5 AS DECIMAL(3,2)))", "(VALUES (1), (2)) v(x)"));
    }

    @Test
    void testPerGroup() {
        assertEquals(List.of(Arrays.asList("a", 14.142135623730951, 19.0, 2L), Arrays.asList("b", null, 30.0, 1L),
                Arrays.asList(null, null, null, 4L)),
                JoinTests.values(engine, "SELECT name, STDDEV(age), "
                        + "MEDIAN(age), MODE(id) FROM t GROUP BY name ORDER BY name"));
    }

    @Test
    void testDISTINCTAndFILTER() {
        ok(engine.register("s", ok(Table.rows("s", List.of(Map.of("g", 1L, "x", 1L, "s", "a"),
                Map.of("g", 1L, "x", 1L, "s", "a"), Map.of("g", 1L, "x", 1L, "s", "b"),
                Map.of("g", 1L, "x", 10L, "s", "a"), Map.of("g", 2L, "x", 3L, "s", "c"),
                Map.of("g", 2L, "x", 3L, "s", "c"))))));
        assertEquals(List.of(4.725815626252609, 3.0, 1L, 14.888888888888891, 2.0), row("STDDEV(DISTINCT x), "
                + "MEDIAN(DISTINCT x), MODE(DISTINCT x), VAR_POP(DISTINCT x), QUANTILE_CONT(DISTINCT x, 0.25)", "s"));
        assertEquals(List.of(List.of(1L, "a", 5.5, "13"), List.of(2L, "c", 3.0, "6")), JoinTests.values(engine,
                "SELECT g, MODE(DISTINCT s), MEDIAN(DISTINCT x), SUM(x) FROM s GROUP BY g ORDER BY g").stream()
                .map(values -> values.stream().map(value -> value instanceof Decimal ? (Object) value.toString()
                        : value).toList())
                .toList());
        // Beside another aggregate, a DISTINCT quantile keeps its fraction.
        assertEquals(List.of(2.0, 6L), row("QUANTILE_CONT(DISTINCT x, 0.25), COUNT(*)", "s"));
        assertEquals(List.of(3.0, "c"), row("MEDIAN(x) FILTER (WHERE x > 1), MODE(s) FILTER (WHERE g = 2)", "s"));
    }

    /**
     * A FILTER over a quantile, an aggregate of two arguments, keeps only the rows where it holds.
     */
    @Test
    void testAFILTEROverAQuantile() {
        assertEquals(List.of(9L, 29.0), row("QUANTILE_DISC(age, 0.25) FILTER (WHERE id > 1), "
                + "QUANTILE_CONT(age, CASE WHEN id = 1 THEN 0.0 ELSE 1.0 END) FILTER (WHERE id > 1)"));
    }

    @Test
    void testTheMessages() {
        for (final var refused : List.of(
                List.of("QUANTILE_CONT(age, 2) FROM t WHERE false", "QUANTILE_CONT takes a fraction between 0 and 1, "
                        + "not 2.0"),
                List.of("QUANTILE_CONT(age, -1) FROM t", "QUANTILE_CONT takes a fraction between 0 and 1, not -1.0"),
                List.of("QUANTILE_CONT(age, 1.5) FROM t", "QUANTILE_CONT takes a fraction between 0 and 1, not 1.5"),
                List.of("QUANTILE_DISC(age, age) FROM t", "QUANTILE_DISC takes a fraction between 0 and 1, not 30.0"),
                List.of("QUANTILE_CONT(age, CAST('NaN' AS DOUBLE)) FROM t", "QUANTILE_CONT takes a fraction between 0 "
                        + "and 1, not NaN"),
                List.of("QUANTILE_CONT(age, 'a') FROM t", "QUANTILE_CONT takes a fraction between 0 and 1 as its "
                        + "second argument, not string"),
                List.of("QUANTILE_CONT(age, NULL) FROM t", "QUANTILE_CONT takes a fraction between 0 and 1 as its "
                        + "second argument, not null"),
                List.of("QUANTILE_CONT(age) FROM t", "QUANTILE_CONT takes 2 arguments, not 1"),
                List.of("QUANTILE_CONT(name, 0.5) FROM t", "QUANTILE_CONT takes a number, a date, a timestamp or a "
                        + "time, not string"),
                List.of("STDDEV(name) FROM t", "STDDEV takes a number, not string"),
                List.of("VAR_POP(age > 3) FROM t", "VAR_POP takes a number, not boolean"),
                List.of("MEDIAN() FROM t", "MEDIAN takes 1 argument, not 0"),
                List.of("MODE(age, 1) FROM t", "MODE takes 1 argument, not 2"),
                List.of("SUM(age, 1) FROM t", "SUM takes 1 argument, not 2"),
                List.of("COUNT(age, 1) FROM t", "COUNT takes 0 or 1 argument, not 2"))) {
            failsWith(engine.execute("SELECT " + refused.getFirst()), Kind.INVALID, refused.get(1));
        }
        // A fraction that is not a literal is read with the rows, so over none it is not read.
        assertEquals(Collections.singletonList((Object) null), row("QUANTILE_CONT(age, 1.5)", "t WHERE false"));
    }
}
