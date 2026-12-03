package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The conditional and numeric functions and the arithmetic and bitwise operators: their types, values and messages.
 */
class NumericFunctionsTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The one row of {@code SELECT select}, a decimal as its text.
     */
    private List<Object> row(final String select) {
        final var rows = JoinTests.values(engine, "SELECT " + select);
        assertEquals(1, rows.size(), select);
        return rows.getFirst().stream().map(value -> value instanceof Decimal ? (Object) value.toString() : value)
                .toList();
    }

    /**
     * That {@code SELECT select} is INVALID, the message containing {@code message}.
     */
    private void fails(final String select, final String message) {
        failsWith(engine.execute("SELECT " + select), Kind.INVALID, message);
    }

    /**
     * Each output column's name and type.
     */
    private List<String> fields(final String select) {
        final var out = new ArrayList<String>();
        for (final Field field : ok(engine.execute("SELECT " + select)).schema().fields()) {
            out.add(field.name() + ":" + field.type().label());
        }
        return out;
    }

    @Test
    void testNULLIFIFNULLIFGREATESTAndLEAST() {
        assertEquals(Arrays.asList(null, 1L, 3L, 1L, 2L, 2L),
                row("NULLIF(1, 1), NULLIF(1, 2), IFNULL(NULL, 3), IF(TRUE, 1, 2), IF(NULL, 1, 2), IIF(1 > 2, 1, 2)"));
        assertEquals(Arrays.asList(3L, 1L, 3L, null, "b", "a"),
                row("GREATEST(1, 3, 2), LEAST(1, 3, 2), GREATEST(1, NULL, 3), "
                        + "LEAST(NULL, NULL), GREATEST('b', NULL, 'a'), LEAST('a', 'b')"));
        final var mixed = ok(engine.execute("SELECT GREATEST(1, 2.5) AS g"));
        assertEquals(DataType.DECIMAL, mixed.schema().fields().getFirst().type());
        assertEquals("2.5", mixed.rows().getFirst().get("g").toString());
    }

    @Test
    void testSIGNLogarithmsRootsAndTrigonometry() {
        assertEquals(List.of(-1L, 0L, 1L, 0L), row("SIGN(-5), SIGN(0), SIGN(2.5), SIGN(-0.0)"));
        assertEquals(List.of(1.0, 0.0, 2.0, 3.0, 2.0, 3.0, 3.0, -2.0),
                row("EXP(0), LN(1), LOG(100), LOG(2, 8), LOG10(100), LOG2(8), CBRT(27), CBRT(-8)"));
        assertEquals(List.of(3.141592653589793, 0.0, 1.0, 0.0, 1.5707963267948966, 0.0, 0.7853981633974483,
                0.7853981633974483),
                row("PI(), SIN(0), COS(0), TAN(0), ASIN(1), ACOS(1), ATAN(1), ATAN2(1, 1)"));
        assertEquals(List.of(Double.POSITIVE_INFINITY), row("EXP(1000)"));
        fails("LN(0)", "logarithm of zero");
        fails("LOG(-2, 8)", "logarithm of a negative number");
        fails("LOG10(-1)", "logarithm of a negative number");
        fails("ASIN(2)", "undefined outside [-1,1]");
    }

    @Test
    void testTRUNCGCDAndLCM() {
        assertEquals(List.of("1", "-1", "1.75", "0", 0L, 10L, 1.0),
                row("TRUNC(1.75), TRUNC(-1.75), TRUNC(1.756, 2), TRUNC(1.75, -1), "
                        + "TRUNC(-7, -1), TRUNC(15, -1), TRUNC(1.5e0)"));
        assertEquals(List.of(6L, 12L, 0L, 6L, 0L), row("GCD(12, 18), LCM(4, 6), GCD(0, 0), GCD(-12, 18), LCM(0, 5)"));
        fails("LCM(9223372036854775807, 2)", "out of range");
    }

    @Test
    void testTYPEOFNamesTypesAsDuckDBDoes() {
        assertEquals(List.of("INTEGER", "VARCHAR", "DOUBLE", "\"NULL\"", "BIGINT", "DATE", "DECIMAL(10,2)", "TINYINT"),
                row("TYPEOF(1), TYPEOF('a'), TYPEOF(1.5e0), TYPEOF(NULL), "
                        + "TYPEOF(CAST(1 AS BIGINT)), TYPEOF(DATE '2024-01-01'), "
                        + "TYPEOF(CAST(1.5 AS DECIMAL(10,2))), TYPEOF(SIGN(5))"));
    }

    @Test
    void testTheConditionalFunctionsAreTypedAndFail() {
        // NULLIF, IFNULL, IF and IIF are CASE and COALESCE.
        assertEquals(List.of("NULLIF:decimal", "NULLIF_2:string", "IFNULL:decimal", "IF:decimal", "IF_5:string",
                "nullif:int32"),
                fields("NULLIF(1.5, 2), NULLIF('a', 'a'), IFNULL(1, 2.5), IF(TRUE, 1, 2.5), IF(FALSE, 'a', NULL), "
                        + "nullif(2, 1)"));
        assertEquals(Arrays.asList("1.5", null, "1.0", "1.0", null, 2L),
                row("NULLIF(1.5, 2), NULLIF('a', 'a'), IFNULL(1, 2.5), IF(TRUE, 1, 2.5), IF(FALSE, 'a', NULL), "
                        + "nullif(2, 1)"));
        assertEquals(List.of("DECIMAL(11,1)", "INTEGER", "INTEGER", "DECIMAL(11,1)", "DECIMAL(11,1)", "DOUBLE",
                "DOUBLE", "BIGINT", "TINYINT"),
                row("TYPEOF(GREATEST(1, 2.5)), TYPEOF(LEAST(CAST(1 AS TINYINT), 2)), TYPEOF(NULLIF(1, 2)), "
                        + "TYPEOF(IF(TRUE, 1, 2.5)), TYPEOF(IFNULL(1, 2.5)), TYPEOF(LN(1)), TYPEOF(PI()), "
                        + "TYPEOF(GCD(1, 2)), TYPEOF(SIGN(2.5))"));
        assertEquals(List.of("2.50", 1L, 2.5, true, 5L, "int16", "date"),
                Arrays.asList(row("GREATEST(1.25, 2.5)").getFirst(), row("LEAST(CAST(1 AS TINYINT), CAST(2 AS "
                        + "SMALLINT))").getFirst(), row("GREATEST(1, CAST(2.5 AS DOUBLE))").getFirst(),
                        row("GREATEST(TRUE, FALSE)").getFirst(), row("GREATEST(5)").getFirst(),
                        fields("LEAST(CAST(1 AS TINYINT), CAST(2 AS SMALLINT)) AS v").getFirst().substring(2),
                        fields("GREATEST(DATE '2024-01-01', DATE '2023-01-01') AS v").getFirst().substring(2)));
        fails("NULLIF(1, 'a')", "A string literal 'a' cannot be compared or combined with a int32 value");
        fails("NULLIF(1)", "NULLIF takes 2 arguments, not 1");
        fails("IF(TRUE, 1)", "IF takes 3 arguments, not 2");
        fails("IFNULL(1, 'a')", "COALESCE has no common type for int32 and string branches; CAST one to the "
                + "other's type");
        fails("IF(1, 2, 3)", "A CASE WHEN condition must be boolean, not int32");
        fails("GREATEST(1, 'a')", "GREATEST has no common type for int32 and string branches");
        fails("GREATEST()", "GREATEST takes at least 1 argument, not 0");
    }

    @Test
    void testTheNumericFunctionsAnswerAndFail() {
        assertEquals(Arrays.asList(null, 0L, -1L, null, null, 2.9999999999999996, 2.9999999999999996,
                1.2599210498948732, 0.0, Double.POSITIVE_INFINITY, 4.0, Double.NaN, Double.NaN,
                Double.POSITIVE_INFINITY, 0.0, null),
                row("SIGN(NULL), SIGN(CAST('NaN' AS DOUBLE)), SIGN(CAST(-3 AS DOUBLE)), LN(NULL), LOG(NULL, 2), "
                        + "LOG(1000), LOG10(1000), CBRT(2), CBRT(0), CBRT(CAST('Infinity' AS DOUBLE)), CBRT(64), "
                        + "LN(CAST('NaN' AS DOUBLE)), ASIN(CAST('NaN' AS DOUBLE)), LN(CAST('Infinity' AS DOUBLE)), "
                        + "EXP(-1000), ATAN2(NULL, 1)"));
        assertEquals(List.of(0.8414709848078965, 0.5403023058681398, -2.356194490192345, 0.6931471805599453,
                3.3219280948873626, 2.095903274289385),
                row("SIN(1), COS(1), ATAN2(-1, -1), LN(2), LOG2(10), LOG(3, 10)"));
        fails("LOG(2, 0)", "cannot take logarithm of zero");
        fails("ACOS(-1.5)", "ACOS is undefined outside [-1,1]");
        fails("PI(1)", "PI takes 0 arguments, not 1");
        fails("LN('a')", "LN takes a number for argument 1, not string");
        fails("SIGN('a')", "SIGN takes a number for argument 1, not string");
        fails("ATAN2(1)", "ATAN2 takes 2 arguments, not 1");
        fails("TRUNC('a')", "TRUNC takes a number for argument 1, not string");
        fails("TRUNC(1.5, 'a')", "TRUNC takes a number for argument 2, not string");
        fails("TRUNC(1.5, 1.5)", "TRUNC needs an integer for argument 2, not 1.5");
        fails("TRUNC(5, 1.5)", "TRUNC needs an integer for argument 2, not 1.5");
        fails("GCD(1.5, 2)", "GCD takes integers, not decimal");
        // A logarithm to base 1 divides by zero, as DuckDB and PostgreSQL refuse it.
        fails("LOG(1, 8)", "division by zero");
    }

    @Test
    void testTRUNCKeepsTypes() {
        // TRUNC's values and types.
        assertEquals(Arrays.asList("1.756", null, null, 1.75, -0.0, "120", 5L, "TINYINT", "DECIMAL(38,2)",
                "DECIMAL(38,0)", "DOUBLE", -10L, "1.750"),
                row("TRUNC(1.756, 5), TRUNC(1.756, NULL), TRUNC(NULL, 1), TRUNC(CAST(1.756 AS DOUBLE), 2), "
                        + "TRUNC(CAST(-1.756 AS DOUBLE), -1), TRUNC(123.45, -1), TRUNC(CAST(5 AS TINYINT)), "
                        + "TYPEOF(TRUNC(CAST(5 AS TINYINT))), TYPEOF(TRUNC(1.756, 2)), TYPEOF(TRUNC(1.756)), "
                        + "TYPEOF(TRUNC(1.5e0, 1)), TRUNC(-15, -1), TRUNC(1.756, 2.0)"));
        assertEquals(List.of(List.of("1.700", "DECIMAL(38,3)")), JoinTests.values(engine,
                "SELECT CAST(TRUNC(1.756, x) AS VARCHAR), TYPEOF(TRUNC(1.756, x)) FROM (SELECT 1 AS x) s"));
        assertEquals(List.of(1e300, 0.0, Double.POSITIVE_INFINITY),
                row("TRUNC(CAST(1e300 AS DOUBLE), 10), TRUNC(CAST(1.5 AS DOUBLE), -400), "
                        + "TRUNC(CAST('Infinity' AS DOUBLE), 2)"));
    }

    @Test
    void testGCDAndLCMOfTheInt64Minimum() {
        // |-2^63| is past int64, so a GCD or LCM that would give it is out of range, as DuckDB refuses it.
        assertEquals(Arrays.asList(null, "BIGINT", 12L, 2L, 0L, 0L),
                row("GCD(NULL, 1), TYPEOF(GCD(CAST(1 AS TINYINT), CAST(2 AS TINYINT))), LCM(-4, 6), "
                        + "GCD(-9223372036854775808, 2), LCM(0, 0), TRUNC(CAST(9000000000000000000 AS BIGINT), -19)"));
        fails("GCD(-9223372036854775808, 0)", "gcd value is out of range");
        fails("GCD(-9223372036854775808, -9223372036854775808)", "gcd value is out of range");
        fails("LCM(-9223372036854775808, 1)", "lcm value is out of range");
        // The int64 minimum truncates at 18 places without wrapping.
        assertEquals(List.of(-9000000000000000000L), row("TRUNC(-9223372036854775808, -18)"));
    }

    @Test
    void testIntegerDivisionPowerAndTheirPrecedence() {
        assertEquals(List.of(3L, -3L, 3L, -3L, 3.75), row("7 // 2, -7 // 2, -7 // -2, 7 // -2, 7.5 // 2"));
        assertEquals(List.of(1024.0, 8.0, 4.0, 64.0, 18.0, 0.5),
                row("2 ^ 10, 2 ** 3, -2 ^ 2, 2 ^ 3 ^ 2, 2 * 3 ^ 2, 2 ^ -1"));
        fails("7 // 0", "division by zero");
    }

    @Test
    void testBitwiseOperatorsBelowAnd() {
        assertEquals(List.of(1L, 7L, 10L, 2L, -6L, 6L, 3L, 1L, 8L, "12"),
                row("5 & 3, 5 | 3, 5 << 1, 5 >> 1, ~5, XOR(5, 3), 1 + 2 & 3, 5 | 3 & 1, 1 << 2 + 1, 1 || 2"));
        fails("1 << 64", "out of range");
        fails("1 << -1", "negative");
        fails("CAST(5 AS TINYINT) << 6", "Overflow in left shift");
        fails("'a' & 1", "takes integers");
    }

    @Test
    void testTheOperatorsAreTypedAndNamed() {
        // The operators' names, types and values.
        assertEquals(List.of("a:int32", "b:int32", "expr:int32", "XOR:int32", "<<:int32", ">>:int32", "//:float64",
                "//_8:float64", "//_9:int64", "POWER:float64"),
                fields("7 // 2 AS a, 5 & 3 AS b, ~5, XOR(5, 3), "
                        + "1 << 2, -8 >> 1, 7.5 // 2, 7 // 2.0, CAST(7 AS BIGINT) // 2, 2 ** 3 ** 2"));
        assertEquals(List.of(3L, 1L, -6L, 6L, 4L, -4L, 3.75, 3.5, 3L, 64.0), row("7 // 2 AS a, 5 & 3 AS b, ~5, "
                + "XOR(5, 3), 1 << 2, -8 >> 1, 7.5 // 2, 7 // 2.0, CAST(7 AS BIGINT) // 2, 2 ** 3 ** 2"));
        final var narrow = "CAST(1 AS SMALLINT) & CAST(3 AS TINYINT) AS a, CAST(1 AS TINYINT) << 3 AS b, "
                + "~CAST(0 AS TINYINT) AS c";
        assertEquals(List.of("a:int16", "b:int8", "c:int8"), fields(narrow));
        assertEquals(List.of(1L, 8L, -1L), row(narrow));
        final var nulls = "NULL & 1, 1 | NULL, NULL << 1, ~NULL, NULL // 2, 2 // NULL";
        assertEquals(List.of("&:int32", "|:int32", "<<:null", "expr:null", "//:int32", "//_6:int32"), fields(nulls));
        assertEquals(Arrays.asList(null, null, null, null, null, null), row(nulls));
        assertEquals(List.of(1073741824L, 4611686018427387904L, -2147483648L, 1L, 70001L, "33"),
                row("1 << 30, CAST(1 AS BIGINT) << 62, -1 << 31, 9223372036854775807 + 0 & 1, "
                        + "CAST(1 AS SMALLINT) | 70000, 1 | 2 || 3"));
        // Each binds as DuckDB has it: bitwise below + and -, `//` with `*`, `^` and `**` above them, `~` a sign.
        assertEquals(List.of(10L, true, true, 9L, 18.0, 4.0, -1L),
                row("2 + 3 << 1, 1 < 2 << 1, 6 & 3 = 2, 10 // 3 * 3, 2 * 3 ** 2, -2 ** 2, ~1 + 1"));
    }

    @Test
    void testTheOperatorsFail() {
        // The operators' messages.
        final var messages = new LinkedHashMap<String, String>();
        messages.put("CAST(-128 AS TINYINT) // CAST(-1 AS TINYINT)", "Overflow in division of -128 // -1");
        messages.put("-9223372036854775808 // -1", "Overflow in division of -9223372036854775808 // -1");
        messages.put("1 << 31", "Overflow in left shift (1 << 31)");
        messages.put("CAST(1 AS BIGINT) << 63", "Overflow in left shift (1 << 63)");
        messages.put("1 << 64", "Left-shift value 64 is out of range");
        messages.put("5 >> 32", "Right-shift value 32 is out of range");
        messages.put("5 >> -1", "Cannot right-shift by negative number -1");
        messages.put("1 << -1", "Cannot left-shift by negative number -1");
        messages.put("1.5 & 1", "& takes integers, not decimal");
        messages.put("1 & 1.5", "& takes integers, not decimal");
        messages.put("~'a'", "~ takes integers, not string");
        messages.put("'a' // 1", "// takes a number for argument 1, not string");
        messages.put("7 // 'a'", "// takes a number for argument 2, not string");
        messages.put("7.5 // 0", "division by zero");
        messages.put("XOR(1)", "XOR takes 2 arguments, not 1");
        messages.put("'a' || 'b' | 'c'", "| takes integers, not string");
        for (final var entry : messages.entrySet()) {
            assertEquals(entry.getValue(), failsWith(engine.execute("SELECT " + entry.getKey()), Kind.INVALID)
                    .message(), entry.getKey());
        }
    }

    @Test
    void testTheOperatorsReadAColumn() {
        // Each operator over a column, a row at a time, as over literals.
        ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("v", 12L),
                Map.of("v", -7L))))));
        assertEquals(List.of(List.of(6L, 4L, 13L, 9L, 48L, 3L, -13L, 144.0)),
                JoinTests.values(engine, "SELECT v // 2, v & 6, v | 1, XOR(v, 5), v << 2, v >> 2, ~v, v ^ 2 FROM t "
                        + "WHERE v > 0"));
        assertEquals(DataType.INT64, ok(engine.execute("SELECT v // 2 AS q FROM t")).schema().fields().getFirst()
                .type());
    }
}
