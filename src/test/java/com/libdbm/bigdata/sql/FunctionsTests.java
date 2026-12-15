package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The function registry: scalar function arguments, functions over text columns, integer literal width, and the
 * registry's checks (unknown names, argument counts and types, aliases, NULL handling).
 */
class FunctionsTests {

    private SQLEngine engine;

    // The fields as name:type.
    private static List<String> fields(final Table table) {
        return table.schema().fields().stream().map(field -> field.name() + ":" + field.type()).toList();
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", Table.of("t", List.of(StringColumn.of("s", List.of("abc"), true).value(),
                IntegerColumn.of("n", DataType.INT64, List.of(Long.MIN_VALUE), false).value()),
                new Schema(List.of(Field.of("s", DataType.STRING), Field.of("n", DataType.INT64)))).value()));
        ok(engine.register("u", Table.of("u", List.of(
                IntegerColumn.of("a", DataType.INT64, List.of(1L, 2L, 3L, 4L), false).value(),
                StringColumn.of("w", List.of("x", "y", "z", "w"), false).value()),
                new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("w", DataType.STRING, false))))
                .value()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Result<Table, ErrorDetails> query(final String expression) {
        return engine.execute("SELECT " + expression + " AS x FROM t");
    }

    private Object value(final String expression) {
        return ok(query(expression)).column("x").value().orElseThrow().value(0);
    }

    private List<Object> column(final String sql, final String name) {
        return ok(engine.execute(sql)).column(name).value().orElseThrow().values();
    }

    // scalar function arguments

    @Test
    void testSUBSTRWithANULLStartOrLengthReturnsNULL() {
        assertNull(value("SUBSTR(s, NULL)"));
        assertNull(value("SUBSTR(s, 1, NULL)"));
    }

    @Test
    void testSUBSTRPositionsFollowPostgres() {
        assertEquals("bc", value("SUBSTR(s, 2)"));
        assertEquals("b", value("SUBSTR(s, 2, 1)"));
        assertEquals("a", value("SUBSTR(s, 0, 2)"));
        assertEquals("a", value("SUBSTR(s, -1, 3)"));
        assertEquals("abc", value("SUBSTR(s, -1)"));
        assertEquals("", value("SUBSTR(s, 5)"));
    }

    @Test
    void testLENGTHAndSUBSTRCountCodePoints() {
        assertEquals(3L, value("LENGTH('a😀b')"));
        assertEquals(1L, value("CHAR_LENGTH('😀')"));
        assertEquals("😀", value("SUBSTR('a😀b', 2, 1)"));
        assertEquals("b", value("SUBSTR('a😀b', 3)"));
        assertEquals("😀", value("SUBSTR('😀😀', 0, 2)"));
    }

    @Test
    void testSUBSTRWithANegativeLengthIsAClearError() {
        failsWith(query("SUBSTR(s, 2, -1)"), Kind.INVALID, "SUBSTR length must not be negative: -1");
    }

    @Test
    void testABSOfTheMinimumInt64OverflowsLike() {
        failsWith(query("ABS(n)"), Kind.INVALID, "integer overflow in \"ABS\": |-9223372036854775808| exceeds the "
                + "signed 64-bit range (cast the argument to a wider/decimal type)");
    }

    @Test
    void testABSOfAnIntegerKeepsItsType() {
        // ABS of an integer keeps its type, as in DuckDB, so a narrow type's minimum has no absolute value.
        final var result = ok(engine.execute("SELECT ABS(CAST(-5 AS TINYINT)) AS a, ABS(CAST(-300 AS SMALLINT)) AS b, "
                + "ABS(CAST(-70000 AS INT)) AS c, ABS(CAST(-1 AS BIGINT)) AS d"));
        assertEquals(List.of(DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64), result.schema().fields()
                .stream().map(Field::type).toList());
        assertEquals(List.of(5L, 300L, 70000L, 1L), new ArrayList<>(result.row(0).values()));
        assertEquals("integer overflow in \"ABS\" of -128: the result exceeds the signed 8-bit range (cast the "
                + "operand to a wider/decimal type)",
                failsWith(engine.execute("SELECT ABS(CAST(-128 AS TINYINT))"),
                        Kind.INVALID).message());
        failsWith(engine.execute("SELECT ABS(CAST(-32768 AS SMALLINT))"), Kind.INVALID, "16-bit");
        failsWith(engine.execute("SELECT ABS(CAST(-2147483648 AS INT))"), Kind.INVALID, "32-bit");
    }

    @Test
    void testABSOfANegativeLiteralIsItsMagnitude() {
        // A negative literal has its magnitude's type, and ABS keeps it, so ABS(-2147483648) is a BIGINT 2147483648.
        final var result = ok(engine.execute("SELECT ABS(-128) AS a, ABS(-32768) AS b, ABS(-2147483649) AS c, "
                + "ABS(-2147483648) AS d"));
        assertEquals(List.of(DataType.INT32, DataType.INT32, DataType.INT64, DataType.INT64), result.schema().fields()
                .stream().map(Field::type).toList());
        assertEquals(List.of(128L, 32768L, 2147483649L, 2147483648L), new ArrayList<>(result.row(0).values()));
        // The int64 minimum has no wider integer type, so its ABS fails.
        assertEquals("integer overflow in \"ABS\": |-9223372036854775808| exceeds the signed 64-bit range (cast "
                + "the argument to a wider/decimal type)",
                failsWith(engine.execute(
                        "SELECT ABS(-9223372036854775808)"), Kind.INVALID).message());
    }

    @Test
    void testArithmeticOnAStringNamesTheOperator() {
        for (final var expression : List.of("'a' + 1", "s + 1", "n * s")) {
            final var error = failsWith(query(expression), Kind.INVALID, "string");
            assertTrue(error.message().matches("(?s).*[+*].*"), expression);
        }
    }

    // text columns

    @Test
    void testComputedResultsAreTypedColumns() {
        final var values = Arrays.asList("b", "", null, "😀", "a", "b", "é");
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < values.size(); i++) {
            final var row = new HashMap<String, Object>();
            row.put("i", (long) i);
            row.put("s", values.get(i));
            rows.add(row);
        }
        final var table = ok(Table.rows("v", rows));
        assertInstanceOf(StringColumn.class, table.column("s").value().orElseThrow());
        ok(engine.register("v", table));
        final var result = ok(engine.execute("SELECT UPPER(s) AS u, s LIKE 'b%' AS m, LENGTH(s) AS n FROM v"));
        assertInstanceOf(StringColumn.class, result.column("u").value().orElseThrow());
        assertEquals(values.stream().map(s -> s == null ? null : s.toUpperCase(Locale.ROOT)).toList(),
                result.column("u").value().orElseThrow().values());
        assertInstanceOf(BoolColumn.class, result.column("m").value().orElseThrow());
        assertEquals(values.stream().map(s -> s == null ? null : s.startsWith("b")).toList(),
                result.column("m").value().orElseThrow().values());
        assertInstanceOf(IntegerColumn.class, result.column("n").value().orElseThrow());
    }

    // The order is the subject of another test, so here the results compare as sets.
    @Test
    void testINAndGROUPBY() {
        final var values = Arrays.asList("b", "\ue000", null, "\ud83d\ude00", "a", "b", "\u00e9");
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < values.size(); i++) {
            final var row = new HashMap<String, Object>();
            row.put("i", (long) i);
            row.put("s", values.get(i));
            rows.add(row);
        }
        ok(engine.register("v", ok(Table.rows("v", rows))));
        assertEquals(Set.of(1L, 4L), Set.copyOf(column("SELECT i FROM v WHERE s IN ('a', '\ue000')", "i")));
        final var groups = new HashSet<>(ok(engine.execute("SELECT s, COUNT(*) AS n FROM v GROUP BY s")).rows());
        final var expected = new HashSet<Map<String, Object>>();
        for (final var pair : List.of(List.of("a", 1L), List.of("b", 2L), List.of("\u00e9", 1L),
                List.of("\ud83d\ude00", 1L), List.of("\ue000", 1L))) {
            expected.add(Map.of("s", pair.getFirst(), "n", pair.get(1)));
        }
        final var nulls = new HashMap<String, Object>();
        nulls.put("s", null);
        nulls.put("n", 1L);
        expected.add(nulls);
        assertEquals(expected, groups);
    }

    private void text() {
        final var values = Arrays.asList("b", "\ue000", null, "\ud83d\ude00", "a", "b", "\u00e9");
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < values.size(); i++) {
            final var row = new HashMap<String, Object>();
            row.put("i", (long) i);
            row.put("s", values.get(i));
            rows.add(row);
        }
        ok(engine.register("t", ok(Table.rows("t", rows))));
    }

    @Test
    void testComparisonsWithALiteralAndWithAColumn() {
        text();
        assertEquals(List.of(1L, 3L, 6L), column("SELECT i FROM t WHERE s > 'b' ORDER BY i", "i"));
        assertEquals(List.of(0L, 5L), column("SELECT i FROM t WHERE s = 'b' ORDER BY i", "i"));
        assertEquals(List.of(0L, 1L, 4L, 5L, 6L), column("SELECT i FROM t WHERE s < '\ud83d\ude00' ORDER BY i", "i"));
        assertEquals(List.of(0L, 1L, 3L, 4L, 5L, 6L),
                column("SELECT a.i FROM t a JOIN t b ON a.i = b.i WHERE a.s <= b.s ORDER BY a.i", "i"));
    }

    @Test
    void testAJoinOnATextKey() {
        text();
        assertEquals(List.of(0L, 0L, 1L, 3L, 4L, 5L, 5L, 6L),
                column("SELECT a.i FROM t a JOIN t b ON a.s = b.s ORDER BY a.i, b.i", "i"));
    }

    // integer literal width

    private Field literal(final String literal) {
        return ok(engine.execute("SELECT " + literal + " AS v")).schema().field("v").orElseThrow();
    }

    @Test
    void testALiteralIsAnINTEGEROrABIGINTPastIt() {
        assertEquals(DataType.INT32, literal("1").type());
        assertEquals(DataType.INT32, literal("200").type());
        assertEquals(DataType.INT32, literal("100000").type());
        assertEquals(DataType.INT64, literal("2147483648").type());
        assertEquals(DataType.INT64, literal("-2147483649").type());
        assertEquals(DataType.INT64, literal("9223372036854775807").type());
    }

    @Test
    void testInt32BoundariesFallOnTheRightSide() {
        assertEquals(DataType.INT32, literal("2147483647").type());
        // A negation keeps its literal's type, as in DuckDB: 2147483648 is a BIGINT, and so is -2147483648.
        assertEquals(DataType.INT64, literal("-2147483648").type());
    }

    @Test
    void testValuesPast231SurviveIntact() {
        assertEquals(List.of(2147483648L), column("SELECT 2147483648 AS v", "v"));
        assertEquals(List.of(9223372036854775807L), column("SELECT 9223372036854775807 AS v", "v"));
    }

    @Test
    void testSELECTAndVALUESAgreeOnAWideLiteral() {
        assertEquals(DataType.INT64, literal("2147483648").type());
        final var result = ok(engine.execute("SELECT n FROM VALUES (2147483648) AS t(n)"));
        assertEquals(DataType.INT64, result.schema().field("n").orElseThrow().type());
        assertEquals(List.of(2147483648L), result.column("n").value().orElseThrow().values());
    }

    // The registry

    @Test
    void testAnUnknownFunctionIsInvalid() {
        failsWith(engine.execute("SELECT FOO(a) FROM u"), Kind.INVALID, "Unknown function: FOO");
        failsWith(engine.execute("SELECT 1 + foo(a) FROM u"), Kind.INVALID, "Unknown function: FOO");
    }

    /**
     * A wrong argument count is INVALID while planning.
     */
    @Test
    void testAWrongArgumentCountIsInvalid() {
        failsWith(engine.execute("SELECT SUBSTR(w) FROM u"), Kind.INVALID, "SUBSTR takes 2 to 3 arguments, not 1");
        failsWith(engine.execute("SELECT upper(w, w) FROM u"), Kind.INVALID, "UPPER takes 1 argument, not 2");
        failsWith(engine.execute("SELECT ROUND() FROM u"), Kind.INVALID, "ROUND takes 1 to 2 arguments, not 0");
        failsWith(engine.execute("SELECT POW(a) FROM u"), Kind.INVALID, "POW takes 2 arguments, not 1");
        failsWith(engine.execute("SELECT SQRT(a, a) FROM u"), Kind.INVALID, "SQRT takes 1 argument, not 2");
    }

    /**
     * A numeric function given a string is refused while planning.
     */
    @Test
    void testANumericFunctionRefusesAStringWhenPlanned() {
        failsWith(engine.execute("SELECT ABS(w) FROM u"), Kind.INVALID,
                "ABS takes a number for argument 1, not string");
        failsWith(engine.execute("SELECT SUBSTR(w, 'a') FROM u"), Kind.INVALID,
                "SUBSTR takes an integer for argument 2, not string");
        // MOD is `%`, with its message.
        failsWith(engine.execute("SELECT MOD(a, w) FROM u"), Kind.INVALID,
                "Cannot apply % to int64 and string; CAST the string to a number");
    }

    @Test
    void testAnUnknownColumnInAnArgumentIsReportedAsUnknown() {
        failsWith(engine.execute("SELECT ABS(nope) FROM u"), Kind.INVALID, "Unknown column: nope");
    }

    @Test
    void testNamesAndAliasesMatchRegardlessOfCase() {
        final var result = ok(engine.execute("SELECT upper(w), Upper(w), CEILING(a), POW(a, 2), CHAR_LENGTH(w), "
                + "SUBSTRING(w, 1, 1) FROM u"));
        assertEquals(List.of("upper:string", "Upper:string", "CEILING:float64", "POW:float64", "CHAR_LENGTH:int64",
                "SUBSTRING:string"), fields(result));
        assertEquals(Arrays.asList("X", "X", 1.0, 1.0, 1L, "x"), new ArrayList<>(result.row(0).values()));
    }

    @Test
    void testNumericFunctionsKeepTypes() {
        final var result = ok(engine.execute("SELECT ROUND(a), FLOOR(a), CEIL(a), SQRT(a), POWER(a, 2), ABS(a), "
                + "MOD(a, 3) FROM u"));
        assertEquals(List.of("ROUND:int64", "FLOOR:float64", "CEIL:float64", "SQRT:float64", "POWER:float64",
                "ABS:int64", "MOD:int64"), fields(result));
        assertEquals(Arrays.asList(3L, 3.0, 3.0, 1.7320508075688772, 9.0, 3L, 0L),
                new ArrayList<>(result.row(2).values()));
        // Division and modulo by zero are INVALID, as in standard SQL.
        failsWith(engine.execute("SELECT MOD(a, 0) FROM u"), Kind.INVALID, "division by zero");
    }

    @Test
    void testDecimalArgumentsReadTheirScale() {
        final var result = ok(engine.execute("SELECT ROUND(2.5), ROUND(2.345, 2), ABS(-2.5), MOD(7.5, 2), "
                + "ABS(CAST(-1.5 AS DECIMAL(5,2))), ROUND(CAST(1.55 AS DECIMAL(5,2)), 1) FROM u"));
        // A decimal argument gives an exact decimal.
        assertEquals(List.of("ROUND:decimal", "ROUND_2:decimal", "ABS:decimal", "MOD:decimal", "ABS_5:decimal",
                "ROUND_6:decimal"), fields(result));
        assertEquals(38, result.schema().get(3).precision());
        assertEquals(1, result.schema().get(3).scale());
        assertEquals("{ROUND=3, ROUND_2=2.35, ABS=2.5, MOD=1.5, ABS_5=1.50, ROUND_6=1.6}",
                result.row(0).toString());
    }

    @Test
    void testRoundingAndPower() {
        final var result = ok(engine.execute("SELECT ROUND(-0.5), POWER(1, CAST('NaN' AS DOUBLE)) FROM u"));
        assertEquals(Arrays.asList(Decimal.of(-1), 1.0), new ArrayList<>(result.row(0).values()));
    }

    /**
     * A NULL digit count gives NULL, as in standard SQL.
     */
    @Test
    void testROUNDWithANULLArgumentIsNULL() {
        final var result = ok(engine.execute("SELECT ROUND(2.5, NULL), ROUND(NULL, 1), ROUND(NULL) FROM u"));
        assertEquals(Arrays.asList(null, null, null), new ArrayList<>(result.row(0).values()));
    }

    @Test
    void testStringFunctionsReadAnyValueAsText() {
        final var result = ok(engine.execute("SELECT UPPER(a), LENGTH(a), CONCAT(w, a, NULL), CONCAT(NULL), "
                + "TRIM('  x  '), LOWER('AbC') FROM u"));
        assertEquals(Arrays.asList("1", 1L, "x1", "", "x", "abc"), new ArrayList<>(result.row(0).values()));
    }

    /**
     * A string function writes a decimal at its scale: UPPER, CONCAT, LENGTH, TRIM and SUBSTR read the decimal's
     * text.
     */
    @Test
    void testAStringFunctionWritesADecimalAtItsScale() {
        final var result = ok(engine.execute("SELECT UPPER(CAST(1.5 AS DECIMAL(5,2))), CONCAT(1.5, 'x'), "
                + "LENGTH(1.5), UPPER(1.50), SUBSTR(-0.05, 1, 3), TRIM(CAST(7 AS DECIMAL(3,1))) FROM u"));
        assertEquals(Arrays.asList("1.50", "1.5x", 3L, "1.50", "-0.", "7.0"), new ArrayList<>(result.row(0).values()));
    }

    /**
     * CONCAT() and COALESCE() with no arguments are INVALID, as in standard SQL.
     */
    @Test
    void testCONCATAndCOALESCETakeAtLeastOneArgument() {
        failsWith(engine.execute("SELECT CONCAT() FROM u"), Kind.INVALID, "CONCAT takes at least 1 argument, not 0");
        failsWith(engine.execute("SELECT coalesce() FROM u"), Kind.INVALID,
                "COALESCE takes at least 1 argument, not 0");
    }

    @Test
    void testANULLArgumentGivesNULL() {
        final var result = ok(engine.execute("SELECT LENGTH(NULL), UPPER(NULL), ABS(NULL), SUBSTR(NULL, 1) FROM u"));
        assertEquals(List.of("LENGTH:int64", "UPPER:string", "ABS:int64", "SUBSTR:string"), fields(result));
        assertEquals(Arrays.asList(null, null, null, null), new ArrayList<>(result.row(0).values()));
    }

    @Test
    void testAFunctionInWhere() {
        assertEquals(List.of(2L), column("SELECT a FROM u WHERE UPPER(w) = 'Y'", "a"));
    }

    @Test
    void testANestedValueIsNotReadAsText() {
        final var children = List.of(Field.of("element", DataType.INT64));
        ok(engine.register("l", Table.of("l", List.of(ListColumn.of("v", DataType.LIST, List.of(List.of(1L, 2L)), false)
                .value()), new Schema(List.of(Field.nested("v", DataType.LIST, children)))).value()));
        failsWith(engine.execute("SELECT UPPER(v) FROM l"), Kind.INVALID, "UPPER cannot read a list as text");
        failsWith(engine.execute("SELECT CONCAT('a', v) FROM l"), Kind.INVALID, "CONCAT cannot read a list as text");
        // A CAST writes it as its text, as DuckDB does.
        assertEquals(List.of("[1, 2]"), column("SELECT CAST(v AS VARCHAR) AS t FROM l", "t"));
    }

    @Test
    void testUPPERAndLOWERMapEachCodePoint() {
        // A code point maps on its own, so the sharp s, which has no one-letter capital, stays.
        final var result = ok(engine.execute("SELECT UPPER('straße') AS a, LOWER('ÀÉÎ') AS b, UPPER('ǆ') AS c"));
        assertEquals(Map.of("a", "STRAßE", "b", "àéî", "c", "Ǆ"), result.row(0));
    }

    /**
     * {@code ||} concatenation, over the correctness tables.
     */
    @Nested
    class Concatenation {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testJoinsTextAndIsNULLWhenEitherSideIs() {
            assertEquals(List.of(Arrays.asList("ab", null, null, "Alice!")), JoinTests.values(fixture,
                    "SELECT 'a' || 'b', name || NULL, NULL || 'x', name || '!' FROM t WHERE id = 1"));
        }

        @Test
        void testANonTextSideTakesItsTextForm() {
            assertEquals(List.of(List.of("v1.5", "12", "d2024-01-02", "s600.50")), JoinTests.values(fixture,
                    "SELECT 'v' || 1.5, 1 || 2, 'd' || CAST('2024-01-02' AS DATE), "
                            + "'s' || CAST(salary AS DECIMAL(10,2)) FROM t WHERE id = 3"));
        }

        @Test
        void testBindsBelowPlusAndMinusAsInDuckDB() {
            assertEquals(List.of(List.of("x3", "abc")),
                    JoinTests.values(fixture, "SELECT 'x' || 1 + 2, 'a' || 'b' || 'c'"));
            assertEquals(List.of(List.of(2L)),
                    JoinTests.values(fixture, "SELECT id FROM t WHERE name || 'x' = 'Bobx'"));
        }
    }

    /**
     * Exact decimal functions, over the correctness tables.
     */
    @Nested
    class ExactDecimals {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        /**
         * The one row of {@code sql}, each value as its text.
         */
        private List<String> texts(final String sql) {
            return JoinTests.values(fixture, sql).getFirst().stream().map(String::valueOf).toList();
        }

        @Test
        void testROUNDKeepsADecimalExact() {
            assertEquals(List.of("1.01", "1234567890123456.79", "-3", "1200", "1.25"), texts("SELECT ROUND(1.005, 2), "
                    + "ROUND(1234567890123456.785, 2), ROUND(-2.5), ROUND(1234.5, -2), ROUND(1.25, 5)"));
            assertEquals(List.of(DataType.DECIMAL), ok(fixture.execute("SELECT ROUND(1.005, 2)")).schema().fields()
                    .stream().map(Field::type).toList());
        }

        @Test
        void testFLOORCEILAndABSKeepADecimalExact() {
            assertEquals(List.of("12345678901234567890", "-2", "-1", "2", "12345678901234567.25", "0.50"),
                    texts("SELECT FLOOR(12345678901234567890.5), FLOOR(-1.5), CEIL(-1.5), CEILING(1.2), "
                            + "ABS(-12345678901234567.25), ABS(-0.50)"));
        }

        @Test
        void testFloatArgumentsKeepTheFloatPath() {
            assertEquals(List.of(List.of(601.0, 600.0, 600.5)), JoinTests.values(fixture,
                    "SELECT ROUND(salary, 0), FLOOR(salary), ABS(salary) FROM t WHERE id = 3"));
        }

        /**
         * An integral decimal is accepted as a ROUND digit count; a SUBSTR position takes an integer type.
         */
        @Test
        void testAnIntegralDecimalIsAcceptedAsAROUNDDigitCountASUBSTRPositionTakesAnIntegerType() {
            // A digit count that is not an integer literal keeps the scale.
            assertEquals(List.of("1.30"), texts("SELECT ROUND(1.25, 1.0)"));
            for (final var sql : List.of("SELECT ROUND(1.25, 1.5)", "SELECT ROUND(salary, 0.5) FROM t")) {
                failsWith(fixture.execute(sql), Kind.INVALID, "needs an integer");
            }
            // As DuckDB: a decimal position is no integer, integral or not.
            for (final var sql : List.of("SELECT SUBSTR('abc', 2.0)", "SELECT SUBSTR('abc', 1.5)",
                    "SELECT SUBSTR('abc', 1, 1.5)")) {
                failsWith(fixture.execute(sql), Kind.INVALID, "takes an integer");
            }
        }

        // A float count, an integral float, and the message.
        @Test
        void testAROUNDDigitCountIsAnyIntegralNumber() {
            assertEquals(List.of("1.30", "1.30", "3.0"), texts("SELECT ROUND(1.25, CAST(1 AS DOUBLE)), "
                    + "ROUND(1.25, 1.00), ROUND(2.5e0, 0.0)"));
            assertEquals(List.of(List.of(601.0)), JoinTests.values(fixture,
                    "SELECT ROUND(salary, 0.0) FROM t WHERE id = 3"));
            final String[][] cases = {{"SELECT ROUND(1.25, 1.5)", "ROUND needs an integer for argument 2, not 1.5"},
                    {"SELECT ROUND(1.25, 2.50)", "ROUND needs an integer for argument 2, not 2.5"},
                    {"SELECT ROUND(1.25, CAST(1.5 AS DOUBLE))", "ROUND needs an integer for argument 2, not 1.5"}};
            for (final var each : cases) {
                assertEquals(each[1], failsWith(fixture.execute(each[0]), Kind.INVALID).message(), each[0]);
            }
            for (final var sql : List.of("SELECT SUBSTR('abc', 1, 2.0)", "SELECT LEFT('abc', 2.0)",
                    "SELECT RIGHT('abc', 1.0)", "SELECT SUBSTR('abc', CAST(2 AS DOUBLE))")) {
                failsWith(fixture.execute(sql), Kind.INVALID, "takes an integer");
            }
        }
    }

    /**
     * The typing of functions and expressions, run as SQL: each result's type, precision and scale.
     */
    @Nested
    class Typing {

        private static final String SCOPE = " FROM (SELECT CAST(1 AS INTEGER) AS a, CAST(2 AS BIGINT) AS b, "
                + "CAST(1.5 AS DECIMAL(10,2)) AS price, 'n' AS name, DATE '2024-01-01' AS d, TRUE AS flag) t";

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        /**
         * Each output field of {@code sql} as {@code type(precision,scale)}, or its type alone.
         */
        private List<String> typed(final String sql) {
            return ok(fixture.execute(sql)).schema().fields().stream().map(field -> field.type() == DataType.DECIMAL
                    ? field.type() + "(" + field.precision() + "," + field.scale() + ")" : field.type().toString())
                    .toList();
        }

        @Test
        void testStringNumericAndCOALESCEResults() {
            assertEquals(List.of("int64", "string", "decimal(38,2)", "float64", "decimal(38,0)", "int8", "int32",
                    "decimal(38,1)"),
                    typed("SELECT LENGTH(name), UPPER(name), "
                            + "ROUND(CAST(1.5 AS DECIMAL(38,3)), 2), ROUND(salary), FLOOR(CAST(1.5 AS DECIMAL(38,3))), "
                            + "ABS(CAST(1 AS TINYINT)), MOD(id, age), COALESCE(id, CAST(1.5 AS DECIMAL(38,1))) FROM t"));
        }

        /**
         * ABS, ROUND, FLOOR and CEIL of a decimal keep its precision, as DuckDB does.
         */
        @Test
        void testABSROUNDFLOORAndCEILOfADecimalKeepItsPrecision() {
            assertEquals(List.of("decimal(5,2)", "decimal(5,1)", "decimal(5,0)", "decimal(5,0)"),
                    typed("SELECT ABS(CAST(-1.5 AS DECIMAL(5,2))), ROUND(CAST(1.5 AS DECIMAL(5,2)), 1), "
                            + "FLOOR(CAST(1.5 AS DECIMAL(5,2))), CEIL(CAST(1.5 AS DECIMAL(5,2)))"));
        }

        @Test
        void testAnAggregateTheTableLacksIsAnUnknownFunction() {
            failsWith(fixture.execute("SELECT KURTOSIS(age) FROM t"), Kind.INVALID, "Unknown function: KURTOSIS");
        }

        @Test
        void testAnUnknownNameOrAWrongArgumentCountIsRejected() {
            failsWith(fixture.execute("SELECT FOO()"), Kind.INVALID, "Unknown function: FOO");
            failsWith(fixture.execute("SELECT upper('x', 2, 3)"), Kind.INVALID, "UPPER takes 1 argument, not 3");
            failsWith(fixture.execute("SELECT SQRT()"), Kind.INVALID, "SQRT takes 1 argument, not 0");
            failsWith(fixture.execute("SELECT ROUND()"), Kind.INVALID, "ROUND takes 1 to 2 arguments, not 0");
            failsWith(fixture.execute("SELECT COALESCE()"), Kind.INVALID, "COALESCE takes at least 1 argument, not 0");
        }

        @Test
        void testEveryExpressionShapeIsTyped() {
            assertEquals(List.of("int32", "decimal(38,2)", "float64", "boolean", "boolean", "boolean", "boolean",
                    "int32", "decimal(10,2)", "decimal(18,3)", "string", "int64", "decimal(10,1)", "int64", "date",
                    "timestamp", "int64"),
                    typed("SELECT t.a + 1, price * 2, price / 2, t.a > 1, NOT flag, "
                            + "name IS NULL, t.a IN (1, 2), -t.a, CAST(t.a AS DECIMAL(10,2)), CAST(price AS DECIMAL), "
                            + "UPPER(name), LENGTH(name), ROUND(price, 1), YEAR(d), DATE_ADD(d, INTERVAL '1 day'), "
                            + "d + INTERVAL '1 hour', d - d" + SCOPE));
        }
    }

    /**
     * The identifier grammar, over the correctness tables.
     */
    @Nested
    class IdentifierGrammar {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testUnderscoreAndUnicodeLettersStartAnUnquotedName() {
            assertEquals(List.of(List.of(1L)), JoinTests.values(fixture, "SELECT _x FROM (SELECT 1 AS \"_x\") s"));
            assertEquals(List.of(List.of(1L, 2L)), JoinTests.values(fixture,
                    "SELECT größe, _ä1 FROM (SELECT 1 AS \"größe\", 2 AS \"_ä1\") s"));
        }

        @Test
        void testLEFTRIGHTFIRSTAndLASTAreNamesWhereNoKeywordFits() {
            assertEquals(List.of(Arrays.asList("ab", "bc", "a\uD834\uDD1E", "bc", null)), JoinTests.values(fixture,
                    "SELECT left('abc', 2), right('abc', 2), left('a\uD834\uDD1Ec', 2), right('abc', -1), "
                            + "left(NULL, 1)"));
            assertEquals(List.of(List.of(1L, 2L)),
                    JoinTests.values(fixture, "SELECT first, last FROM (SELECT 1 AS first, 2 AS last) s"));
        }

        @Test
        void testNULLSFIRSTAndLEFTJOINKeepTheirMeaning() {
            assertEquals(List.of(Collections.singletonList((Object) null), List.of(9L)), JoinTests.values(fixture,
                    "SELECT age FROM t WHERE id IN (2, 4) ORDER BY age NULLS FIRST"));
            assertEquals(List.of(List.of(6L)),
                    JoinTests.values(fixture, "SELECT COUNT(*) FROM t LEFT JOIN u ON t.id = u.tid"));
            assertEquals(List.of(List.of(5L)),
                    JoinTests.values(fixture, "SELECT COUNT(*) FROM t a RIGHT JOIN u b ON a.id = b.tid"));
        }

        @Test
        void testAReservedWordAsANameFailsNamingTheWord() {
            failsWith(fixture.execute("SELECT select FROM t"), Kind.INVALID, "reserved word SELECT");
        }
    }
}
