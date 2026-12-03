package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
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
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * IN, LIKE, BETWEEN and IS: three-valued IN and NOT IN over value lists, LIKE across line terminators, without
 * backtracking blowup and by code point, no implicit coercion of string literals to numbers, IN lists with BETWEEN,
 * the validation of IS operands, and the operand types of a comparison.
 */
class PredicatesTests {

    private SQLEngine engine;

    private static Table ints(final String name, final List<Long> values, final boolean nullable) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("n", DataType.INT64, values, nullable))),
                new Schema(List.of(Field.of("n", DataType.INT64, nullable)))));
    }

    private static Table strings(final String name, final List<String> values) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < values.size(); i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", (long) i + 1);
            row.put("s", values.get(i));
            rows.add(row);
        }
        return ok(Table.rows(name, rows));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The IN expression's value per row: true, false or null (UNKNOWN).
     */
    private List<Object> truth(final String sql) {
        return ok(engine.execute(sql)).column("r").value().orElseThrow().values();
    }

    private List<Object> ids(final String predicate) {
        return ok(engine.execute("SELECT id FROM t WHERE " + predicate)).column("id").value().orElseThrow().values();
    }

    private List<Object> col(final String sql) {
        return ok(engine.execute(sql)).column("n").value().orElseThrow().values();
    }

    private Set<Object> set(final String sql) {
        return Set.copyOf(col(sql));
    }

    // IN / NOT IN three-valued logic

    private void three() {
        ok(engine.register("t", ints("t", List.of(1L, 3L), true)));
        ok(engine.register("u", ints("u", Arrays.asList(1L, null), true)));
    }

    @Test
    void testANULLInTheListMakesANonMatchUNKNOWNNotFalse() {
        three();
        assertEquals(Arrays.asList(true, null), truth("SELECT n IN (1, 2, NULL) AS r FROM t"));
    }

    @Test
    void testWithoutANULLTheListBehavesClassically() {
        three();
        assertEquals(List.of(true, false), truth("SELECT n IN (1, 2) AS r FROM t"));
        assertEquals(List.of(false, true), truth("SELECT n NOT IN (1, 2) AS r FROM t"));
    }

    @Test
    void testNOTINAMatchIsFALSEEvenWhenTheListHoldsNULL() {
        three();
        assertEquals(Arrays.asList(false, null), truth("SELECT n NOT IN (1, NULL) AS r FROM t"));
    }

    @Test
    void testANULLProbeIsUNKNOWNAgainstAnyList() {
        three();
        assertEquals(Arrays.asList(true, null), truth("SELECT n IN (1, 2) AS r FROM u"));
        assertEquals(Arrays.asList(false, null), truth("SELECT n NOT IN (1, 2) AS r FROM u"));
    }

    @Test
    void testWHEREKeepsOnlyTRUEUNKNOWNIsExcludedLikeFalse() {
        three();
        assertEquals(List.of(1L), col("SELECT n FROM t WHERE n IN (1, 2, NULL)"));
        assertEquals(0, ok(engine.execute("SELECT n FROM t WHERE n NOT IN (1, NULL)")).rows().size());
    }

    @Test
    void testINOverStrings() {
        three();
        ok(engine.register("s", ok(Table.of("s", List.of(ok(StringColumn.of("n", List.of("a", "b", "c"), false))),
                new Schema(List.of(Field.of("n", DataType.STRING)))))));
        assertEquals(List.of(true, false, true), truth("SELECT n IN ('a', 'c') AS r FROM s"));
    }

    @Test
    void testAnIntLiteralMatchesAFloatColumn() {
        three();
        ok(engine.register("f", ok(Table.of("f", List.of(ok(FloatColumn.of("n", DataType.FLOAT64,
                List.of(1.0, 2.5), false))), new Schema(List.of(Field.of("n", DataType.FLOAT64)))))));
        assertEquals(List.of(true, false), truth("SELECT n IN (1) AS r FROM f"));
        assertEquals(List.of(false, true), truth("SELECT n IN (2.5) AS r FROM f"));
    }

    @Test
    void testANonLiteralListElementStillEvaluates() {
        three();
        assertEquals(List.of(true, true), truth("SELECT n IN (n, 2) AS r FROM t"));
    }

    @Test
    void testINMatchesADecimalColumnAndAgreesWith() {
        three();
        ok(engine.register("d", ok(Table.of("d", List.of(ok(ListColumn.of("n", DataType.DECIMAL,
                List.of(BigInteger.valueOf(100), BigInteger.valueOf(250)), false))),
                new Schema(List.of(new Field("n", DataType.DECIMAL, false, Map.of(), null, List.of(), 10, 2,
                        null)))))));
        assertEquals(List.of(true, false), truth("SELECT n IN (1.00) AS r FROM d"));
        assertEquals(truth("SELECT n = 1.00 AS r FROM d"), truth("SELECT n IN (1.00) AS r FROM d"));
        assertEquals(List.of(true, true), truth("SELECT n IN (1.00, 2.5) AS r FROM d"));
        assertEquals(List.of(false, true), truth("SELECT n NOT IN (1.00) AS r FROM d"));
    }

    @Test
    void testALargeINListStaysCorrect() {
        three();
        final var list = IntStream.range(0, 1000).mapToObj(i -> String.valueOf(i + 100))
                .collect(Collectors.joining(", "));
        assertEquals(List.of(false, false), truth("SELECT n IN (" + list + ") AS r FROM t"));
        assertEquals(List.of(true, false), truth("SELECT n IN (1, " + list + ") AS r FROM t"));
    }

    @Test
    void testAnEmptyINListIsAParseError() {
        three();
        failsWith(engine.execute("SELECT n FROM t WHERE n IN ()"), Kind.INVALID);
    }

    // The comparison path (a float or decimal probe, an element that is not constant) and the bind step.
    @Test
    void testTheComparisonPathAgrees() {
        ok(engine.register("p", ok(Table.of("p", List.of(
                ok(IntegerColumn.of("a", DataType.INT64, List.of(1L, 2L, 3L, 4L), false)),
                ok(FloatColumn.of("f", DataType.FLOAT64, List.of(1.0, -0.0, Double.NaN, 2.5), false)),
                ok(ListColumn.of("d", DataType.DECIMAL, List.of(BigInteger.valueOf(100), BigInteger.valueOf(250),
                        BigInteger.valueOf(1000), BigInteger.valueOf(5)), false))),
                new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("f", DataType.FLOAT64, false),
                        new Field("d", DataType.DECIMAL, false, Map.of(), null, List.of(), 10, 2, null)))))));
        assertEquals(List.of(true, true, false, false), truth("SELECT f IN (0, 1) AS r FROM p"));
        // NaN equals NaN.
        assertEquals(List.of(false, false, true, false), truth("SELECT f IN (CAST('NaN' AS DOUBLE)) AS r FROM p"));
        assertEquals(List.of(true, true, false, true), truth("SELECT d IN (1, 2.5, 0.05) AS r FROM p"));
        assertEquals(Arrays.asList(false, null, null, null), truth("SELECT d NOT IN (1, NULL) AS r FROM p"));
        assertEquals(Arrays.asList(true, null, null, null), truth("SELECT 1 IN (a, NULL) AS r FROM p"));
        assertEquals(List.of(true, false, false, false), truth("SELECT a IN (1, a + 1) AS r FROM p"));
        failsWith(engine.execute("SELECT a IN (zz) AS r FROM p"), Kind.INVALID, "Unknown column: zz");
    }

    // LIKE spans line terminators

    private void lines() {
        ok(engine.register("t", strings("t", List.of("line1\nline2", "plain", "a\nb", "a\rb"))));
    }

    @Test
    void testMatchesEveryValueNewlinesIncluded() {
        lines();
        assertEquals(List.of(1L, 2L, 3L, 4L), ids("s LIKE '%'"));
    }

    @Test
    void testSubstringSpansANewline() {
        lines();
        assertEquals(List.of(1L), ids("s LIKE '%line2%'"));
    }

    @Test
    void testMatchesANewlineAsASingleCharacter() {
        lines();
        assertEquals(List.of(3L, 4L), ids("s LIKE 'a_b'"));
    }

    @Test
    void testACarriageReturnIsMatchedToo() {
        lines();
        assertEquals(List.of(4L), ids("s LIKE '%\rb'"));
    }

    @Test
    void testNOTLIKEStaysTheComplement() {
        lines();
        assertEquals(List.of(), ids("s NOT LIKE '%'"));
    }

    @Test
    void testAPatternThatShouldNotMatchStillDoesNot() {
        lines();
        assertEquals(List.of(), ids("s LIKE 'zzz%'"));
    }

    // LIKE runs without backtracking blowup

    private void runs() {
        ok(engine.register("t", strings("t", List.of("a".repeat(200), "a".repeat(200) + "b", "", "abcabc"))));
    }

    @Test
    void testAPathologicalPatternFinishesQuickly() {
        runs();
        final var start = System.nanoTime();
        assertEquals(List.of(2L), ids("s LIKE '%a%a%a%a%a%a%b'"));
        assertTrue(Duration.ofNanos(System.nanoTime() - start).compareTo(Duration.ofSeconds(2)) < 0);
    }

    @Test
    void testEmptyPatternMatchesOnlyTheEmptyString() {
        runs();
        assertEquals(List.of(3L), ids("s LIKE ''"));
    }

    @Test
    void testAloneMatchesTheEmptyString() {
        runs();
        assertEquals(List.of(1L, 2L, 3L, 4L), ids("s LIKE '%'"));
    }

    @Test
    void testALaterRetriesAfterAFailedPartialMatch() {
        runs();
        assertEquals(List.of(4L), ids("s LIKE '%bc'"));
        assertEquals(List.of(4L), ids("s LIKE 'a%c%c'"));
        assertEquals(List.of(4L), ids("s LIKE '%cab%'"));
    }

    @Test
    void testMustConsumeExactlyOneCharacter() {
        runs();
        assertEquals(List.of(4L), ids("s LIKE 'abcab_'"));
        assertEquals(List.of(), ids("s LIKE 'abcabc_'"));
    }

    // LIKE matches code points

    private void points() {
        ok(engine.register("t", strings("t", List.of("😀", "a😀b", "ab"))));
    }

    @Test
    void testMatchesAnEmoji() {
        points();
        assertEquals(List.of(1L), ids("s LIKE '_'"));
        assertEquals(List.of(2L), ids("s LIKE 'a_b'"));
    }

    @Test
    void testDoesNotMatchASingleEmoji() {
        points();
        assertEquals(List.of(3L), ids("s LIKE '__'"));
    }

    @Test
    void testALiteralEmojiInThePatternMatchesItself() {
        points();
        assertEquals(List.of(1L, 2L), ids("s LIKE '%😀%'"));
    }

    // no implicit coercion of string literals to numbers

    private void coercion() {
        ok(engine.register("t", ok(Table.of("t", List.of(
                ok(IntegerColumn.of("n", DataType.INT64, List.of(1L, 2L, 3L), false)),
                ok(StringColumn.of("s", List.of("1", "2", "3")))),
                new Schema(List.of(Field.of("n", DataType.INT64), Field.of("s", DataType.STRING)))))));
    }

    // Each predicate that compares a number with a string is rejected before execution.
    @Test
    void testWHEREWhereIsRejectedBeforeExecution() {
        coercion();
        for (final var where : List.of("n = '1'", "n < '3'", "'3' > n", "n IN ('1', '2')", "n + '1' = 2")) {
            final var error = failsWith(engine.execute("SELECT n FROM t WHERE " + where), Kind.INVALID);
            assertTrue(error.message().contains("int64") && error.message().contains("string")
                    && error.message().contains("CAST"), () -> where + ": " + error.message());
        }
    }

    @Test
    void testAnExplicitCASTComparesAsANumber() {
        coercion();
        assertEquals(List.of(1L), col("SELECT n FROM t WHERE n = CAST('1' AS BIGINT)"));
    }

    @Test
    void testStringsStillCompareWithStrings() {
        coercion();
        assertEquals(List.of(2L), col("SELECT n FROM t WHERE s = '2'"));
    }

    // IN-list + BETWEEN

    private void five() {
        ok(engine.register("t", ints("t", List.of(1L, 2L, 3L, 4L, 5L), false)));
    }

    @Test
    void testINValueList() {
        five();
        assertEquals(Set.of(2L, 4L), set("SELECT n FROM t WHERE n IN (2, 4)"));
    }

    @Test
    void testNOTINValueList() {
        five();
        assertEquals(Set.of(1L, 3L, 5L), set("SELECT n FROM t WHERE n NOT IN (2, 4)"));
    }

    @Test
    void testSingleElementIN1Matches() {
        five();
        assertEquals(List.of(3L), col("SELECT n FROM t WHERE n IN (3)"));
    }

    @Test
    void testBETWEENIsInclusive() {
        five();
        assertEquals(List.of(2L, 3L, 4L), col("SELECT n FROM t WHERE n BETWEEN 2 AND 4"));
    }

    @Test
    void testNOTBETWEEN() {
        five();
        assertEquals(Set.of(1L, 5L), set("SELECT n FROM t WHERE n NOT BETWEEN 2 AND 4"));
    }

    @Test
    void testBETWEENComposesWithANDItsANDIsConsumedByThePredicate() {
        five();
        assertEquals(List.of(2L, 4L), col("SELECT n FROM t WHERE n BETWEEN 2 AND 4 AND n <> 3"));
    }

    // IS operand validation

    @Test
    void testXISNonBooleanLiteralFailsLoudWasSilentISNULL() {
        ok(engine.register("t", ints("t", List.of(1L, 2L), false)));
        failsWith(engine.execute("SELECT n FROM t WHERE n IS 5"), Kind.UNSUPPORTED);
        failsWith(engine.execute("SELECT n FROM t WHERE n IS NOT 5"), Kind.UNSUPPORTED);
    }

    @Test
    void testISNULLISNOTNULLISTRUEKeepWorking() {
        ok(engine.register("t", ints("t", List.of(1L, 2L), false)));
        assertEquals(0, ok(engine.execute("SELECT n FROM t WHERE n IS NULL")).rows().size());
        assertEquals(2, ok(engine.execute("SELECT n FROM t WHERE n IS NOT NULL")).rows().size());
    }

    @Test
    void testABooleanAgainstANumberIsInvalid() {
        // Standard SQL compares no boolean with a number.
        for (final var sql : List.of("SELECT 1 = true", "SELECT 1 IN (true)", "SELECT true IN (1, 2)",
                "SELECT 2.5 < false")) {
            failsWith(engine.execute(sql), Kind.INVALID, "Cannot compare a");
        }
        // No boolean arithmetic, refused while planning.
        failsWith(engine.execute("SELECT true + 1"), Kind.INVALID,
                "Cannot apply + to boolean and int32; CAST the boolean to a number");
        assertTrue(engine.execute("SELECT true = false, true IN (false), CAST(true AS INT) = 1").ok());
    }

    /**
     * The operand types a comparison takes.
     */
    @Nested
    class OperandTypes {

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
        void testAStringLiteralAgainstABooleanIsReadAsABoolean() {
            assertEquals(List.of(List.of(true, false)), JoinTests.values(fixture, "SELECT 'true' = TRUE, TRUE = 'f'"));
            assertEquals(List.of(List.of(1L), List.of(3L), List.of(10L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE (age > 25) = 'yes' ORDER BY id"));
            failsWith(fixture.execute("SELECT 'maybe' = TRUE"), Kind.INVALID, "'maybe'");
        }

        @Test
        void testPairsWithNoCommonTypeFailAtPlanTime() {
            for (final var sql : List.of("SELECT TRUE = 1", "SELECT id FROM t WHERE (age > 25) = 1",
                    "SELECT id FROM t WHERE (age > 25) > 0", "SELECT DATE '2024-01-01' = 1",
                    "SELECT id FROM t WHERE name = TRUE", "SELECT id FROM t WHERE (age > 25) IN (1)",
                    "SELECT id FROM t WHERE dept IN (DATE '2024-01-01')",
                    "SELECT id FROM t WHERE (age > 25) BETWEEN 0 AND 1")) {
                failsWith(fixture.execute(sql), Kind.INVALID, "CAST");
            }
        }

        @Test
        void testAStringColumnAgainstADateAsksForACAST() {
            final var source = "WITH s AS (SELECT '2024-01-05' AS v) ";
            failsWith(fixture.execute(source + "SELECT v FROM s WHERE v = DATE '2024-01-05'"), Kind.INVALID, "CAST");
            assertEquals(List.of(List.of("2024-01-05")), JoinTests.values(fixture,
                    source + "SELECT v FROM s WHERE CAST(v AS DATE) = DATE '2024-01-05'"));
        }

        @Test
        void testComparablePairsAreUnchanged() {
            assertEquals(List.of(List.of(1L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE (age > 25) = TRUE AND age = 30.0 AND salary > 1000"));
            assertEquals(List.of(List.of(true, true)), JoinTests.values(fixture,
                    "SELECT CAST(DATE '2024-01-01' AS TIMESTAMP) = DATE '2024-01-01', "
                            + "DATE '2024-01-02' > '2024-01-01'"));
            assertEquals(List.of(Arrays.asList(null, null)), JoinTests.values(fixture,
                    "SELECT NULL = 1, TRUE = NULL"));
        }
    }

    /**
     * Comparisons of mismatched types, run as SQL over the correctness tables.
     */
    @Nested
    class Mismatches {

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
        void testOperandsWithNoValidTypeTogetherAreErrors() {
            failsWith(fixture.execute("SELECT id FROM t WHERE id = 'x'"), Kind.INVALID, "string literal 'x'");
            failsWith(fixture.execute("SELECT id FROM t WHERE (age > 25) = 1"), Kind.INVALID,
                    "Cannot compare a boolean");
            failsWith(fixture.execute("SELECT id FROM t WHERE name = DATE '2024-01-05'"), Kind.INVALID,
                    "Cannot compare a string with a date");
            failsWith(fixture.execute("SELECT CASE WHEN age > 25 THEN id ELSE 'x' END FROM t"), Kind.INVALID,
                    "CASE has no common type");
            failsWith(fixture.execute("SELECT COALESCE(id, 'x') FROM t"), Kind.INVALID,
                    "COALESCE has no common type");
            failsWith(fixture.execute("SELECT YEAR(name) FROM t"), Kind.INVALID, "takes a DATE, TIMESTAMP or TIME");
            failsWith(fixture.execute("SELECT id FROM t WHERE (age > 25) = 'maybe'"), Kind.INVALID, "'maybe'");
        }

        @Test
        void testAnIntervalLiteralIsAValueOneLessADateIsAnError() {
            assertEquals(DataType.INTERVAL, ok(fixture.execute("SELECT INTERVAL '1 day' AS v")).schema().fields()
                    .getFirst().type());
            failsWith(fixture.execute("WITH s AS (SELECT DATE '2024-01-05' AS d) SELECT INTERVAL '1 day' - d FROM s"),
                    Kind.INVALID, "Cannot apply - to interval and date");
        }
    }

    /**
     * Coercions, run as SQL: a string literal compared with a date, timestamp, time or boolean is read as one.
     */
    @Nested
    class Coercions {

        private static final String SOURCE = "WITH s AS (SELECT DATE '2024-01-05' AS d, TRUE AS flag) ";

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
        void testAStringLiteralComparedWithADateOrBooleanIsReadAsOne() {
            assertEquals(List.of(List.of(true, true, true)), JoinTests.values(fixture, SOURCE
                    + "SELECT d = '2024-01-05', flag = 'yes', d IN ('2024-01-05') FROM s"));
        }

        @Test
        void testReadsAStringLiteralAsTheOtherSideType() {
            assertEquals(List.of(List.of(true, true, false)), JoinTests.values(fixture, SOURCE
                    + "SELECT flag = 'yes', d > '2024-01-02', flag = 'N' FROM s"));
            failsWith(fixture.execute(SOURCE + "SELECT d + '2024-01-02' FROM s"), Kind.INVALID);
            failsWith(fixture.execute("SELECT id FROM t WHERE id = 'x'"), Kind.INVALID, "string literal 'x'");
            failsWith(fixture.execute(SOURCE + "SELECT flag = 'maybe' FROM s"), Kind.INVALID, "'maybe'");
        }
    }
}
