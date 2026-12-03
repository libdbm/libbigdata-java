package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Window functions and frames answer as DuckDB 1.4.1 does: NTILE, RANGE bounds in the key type, RANGE offsets over
 * dates and times, and double SUM and AVG over moving frames.
 */
class WindowFramesTests {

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
     * Each row's values in column order.
     */
    private List<List<Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> (List<Object>) new ArrayList<Object>(row.values()))
                .toList();
    }

    /**
     * An invalid frame offset, LAG or LEAD offset or NTH_VALUE position is refused, each with its message.
     */
    @Test
    void testAnOffsetOrPositionIsRefused() {
        final var values = " FROM (VALUES (1), (2)) v(x)";
        final var cases = List.of(
                List.of("SELECT SUM(x) OVER (ORDER BY x ROWS 1.5 PRECEDING)", "A ROWS frame offset is a whole number"),
                List.of("SELECT SUM(x) OVER (ORDER BY x ROWS NULL PRECEDING)", "A window frame offset cannot be NULL"),
                List.of("SELECT SUM(x) OVER (ORDER BY x ROWS -1 PRECEDING)",
                        "A window frame offset must not be negative, got -1"),
                List.of("SELECT SUM(x) OVER (ORDER BY x ROWS x PRECEDING)",
                        "A window frame offset takes a constant number"),
                List.of("SELECT SUM(x) OVER (ORDER BY x ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING)",
                        "A window frame cannot start after it ends"),
                List.of("SELECT LAG(x, x - 2) OVER (ORDER BY x)", "LAG takes an offset of 0 or more, not -1"),
                List.of("SELECT NTH_VALUE(x, 0) OVER (ORDER BY x)", "NTH_VALUE takes a position of 1 or more, not 0"),
                List.of("SELECT COUNT(*) OVER (ORDER BY CAST(x AS VARCHAR) RANGE 1 PRECEDING)",
                        "A RANGE frame with an offset orders by a number, a date or a time, not string"),
                List.of("SELECT COUNT(*) OVER (ORDER BY x, x RANGE 1 PRECEDING)",
                        "A RANGE frame with an offset takes exactly one ORDER BY key"));
        for (final var test : cases) {
            failsWith(engine.execute(test.getFirst() + values), Kind.INVALID, test.get(1));
        }
    }

    /**
     * ORDER BY a window call the SELECT list does not hold answers, as DuckDB 1.5.5 does.
     */
    @Test
    void testAWindowCallOnlyInORDERBYOrdersTheRows() {
        assertEquals(List.of(List.of(3L), List.of(2L), List.of(1L)),
                rows("SELECT x FROM (VALUES (1), (2), (3)) v(x) ORDER BY ROW_NUMBER() OVER (ORDER BY x DESC)"));
        assertEquals(List.of(List.of("b", 2L), List.of("a", 1L)),
                rows("SELECT g, COUNT(*) AS n FROM (VALUES ('b'), ('a'), ('b')) v(g) GROUP BY g "
                        + "ORDER BY RANK() OVER (ORDER BY COUNT(*) DESC), g"));
    }

    /**
     * An exact SUM over a frame that needs more than 38 digits is INVALID, as a GROUP BY SUM is.
     */
    /**
     * A framed COUNT counts the non-null values of any column, not only a numeric one.
     */
    @Test
    void testAFramedCountCountsAnyColumn() {
        final var values = "(VALUES (1, 'a', DATE '2024-01-01'), (2, NULL, DATE '2024-01-02'), (3, 'c', NULL),"
                + " (4, 'd', DATE '2024-01-04')) v(i, s, d)";
        assertEquals(List.of(List.of(1L, 1L), List.of(1L, 2L), List.of(1L, 1L), List.of(2L, 1L)),
                rows("SELECT COUNT(s) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS a,"
                        + " COUNT(d) OVER (ORDER BY i RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS b FROM " + values
                        + " ORDER BY i"));
    }

    @Test
    void testAnExactFrameSumPast38DigitsIsInvalid() {
        final var max = "CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))";
        failsWith(engine.execute("SELECT SUM(x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM "
                + "(VALUES (1, " + max + "), (2, " + max + ")) v(i, x)"), Kind.INVALID,
                "decimal overflow in \"SUM\": the sum needs more than 38 digits");
    }

    /**
     * An aggregate recomputed over each row's frame reads at most {@code maxJoinPairs} rows in all.
     */
    @Test
    void testARecomputedFrameReadsWithinMaxJoinPairs() {
        final var capped = ok(SQLEngine.open(EngineOptions.builder().maxJoinPairs(3L).build()));
        try {
            final var sql = "SELECT STRING_AGG(CAST(x AS VARCHAR), ',') OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND "
                    + "CURRENT ROW) AS s FROM (VALUES (1), (2), (3)) v(x)";
            failsWith(capped.execute(sql), Kind.LIMIT, "STRING_AGG over its window frame read more than 3 rows "
                    + "(maxJoinPairs)");
            assertEquals(List.of(List.of("1"), List.of("1,2"), List.of("2,3")), rows(sql + " ORDER BY s"));
        } finally {
            capped.close();
        }
    }

    /**
     * NTILE splits the rows into buckets as DuckDB does.
     */
    @Nested
    class NTILE {

        @Test
        void testEachCallInOneWindowUsesItsOwnBucketCount() {
            assertEquals(List.of(List.of(1L, 1L, 1L, 1L), List.of(2L, 1L, 1L, 1L), List.of(3L, 1L, 2L, 2L),
                    List.of(4L, 2L, 2L, 2L), List.of(5L, 2L, 3L, 3L), List.of(6L, 2L, 3L, 4L)),
                    rows("SELECT x, NTILE(2) OVER (ORDER BY x) AS a, NTILE(3) OVER (ORDER BY x) AS b, "
                            + "NTILE(4) OVER (ORDER BY x) AS c FROM (VALUES (1), (2), (3), (4), (5), (6)) v(x) "
                            + "ORDER BY x"));
        }

        @Test
        void testABucketCountBelow1IsRefusedInAnyCall() {
            failsWith(engine.execute("SELECT NTILE(2) OVER (ORDER BY x) AS a, NTILE(0) OVER (ORDER BY x) AS b FROM "
                    + "(VALUES (1), (2)) v(x)"), Kind.INVALID, "NTILE takes a number of buckets");
        }
    }

    /**
     * RANGE bounds are compared in the key type.
     */
    @Nested
    class RANGEBoundsInTheKeyType {

        /**
         * COUNT(*) over each row's frame, keyed by the ORDER BY value.
         */
        private List<List<Object>> counts(final String frame, final String values) {
            return rows("SELECT x, COUNT(*) OVER (ORDER BY x " + frame + ") AS c FROM (VALUES " + values + ") v(x) "
                    + "ORDER BY x");
        }

        /**
         * The counts alone.
         */
        private List<Object> column(final String frame, final String values) {
            return counts(frame, values).stream().map(row -> row.get(1)).toList();
        }

        @Test
        void testIntegersPast253AreNotRounded() {
            assertEquals(List.of(List.of(9007199254740992L, 1L), List.of(9007199254740993L, 2L),
                    List.of(9007199254740994L, 2L)),
                    counts("RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
                            "(9007199254740992), (9007199254740993), (9007199254740994)"));
        }

        @Test
        void testADECIMAL3820KeyWithADecimalOffsetIsExact() {
            assertEquals(List.of(1L, 2L, 2L), column("RANGE BETWEEN 0.01 PRECEDING AND CURRENT ROW",
                    "(CAST('1.00000000000000000001' AS DECIMAL(38,20))), (CAST('1.01000000000000000001' AS "
                            + "DECIMAL(38,20))), (CAST('1.01000000000000000002' AS DECIMAL(38,20)))"));
        }

        @Test
        void testDescendingBothWaysPast253() {
            assertEquals(List.of(2L, 2L, 2L, 2L), rows("SELECT x, COUNT(*) OVER (ORDER BY x DESC RANGE BETWEEN 1 "
                    + "PRECEDING AND 1 FOLLOWING) AS c FROM (VALUES (9007199254740992), (9007199254740993), "
                    + "(9007199254740995), (9007199254740996)) v(x) ORDER BY x").stream().map(row -> row.get(1))
                    .toList());
        }

        @Test
        void testNULLKeysAreTheirOwnPeersEqualKeysShareAFrame() {
            // An integer SUM is an exact decimal.
            assertEquals(List.of("1 5", "2 5", "2 5", "4 4", "null null", "null null"), rows("SELECT x, SUM(x) OVER "
                    + "(ORDER BY x RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s FROM (VALUES (1), (NULL), (2), "
                    + "(2), (4), (NULL)) v(x) ORDER BY x NULLS LAST").stream().map(row -> row.getFirst() + " "
                            + row.get(1))
                    .toList());
        }

        @Test
        void testFramesWhollyBeforeOrAfterTheRowMayBeEmpty() {
            final var values = "(1), (2), (4), (8), (9)";
            assertEquals(List.of(1L, 0L, 2L, 0L, 0L), column("RANGE BETWEEN 3 FOLLOWING AND 5 FOLLOWING", values));
            assertEquals(List.of(0L, 0L, 1L, 1L, 1L), column("RANGE BETWEEN 5 PRECEDING AND 3 PRECEDING", values));
        }

        @Test
        void testAnOffsetOfAWiderTypeThanTheKeyIsNotTruncated() {
            assertEquals(List.of(1L, 2L, 2L, 2L), column("RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW",
                    "(1), (2), (3), (4)"));
            assertEquals(List.of(1L, 2L, 2L), column("RANGE BETWEEN 1 PRECEDING AND 0.5 FOLLOWING", "(1), (2), (3)"));
            assertEquals(List.of(1L, 1L), column("RANGE BETWEEN 0.05 PRECEDING AND CURRENT ROW",
                    "(CAST(1.1 AS DECIMAL(5,1))), (CAST(1.2 AS DECIMAL(5,1)))"));
        }

        @Test
        void testDoublesKeepNaNAndInfinityAsPeersOfThemselves() {
            assertEquals(List.of(1L, 1L, 2L, 1L, 1L), column("RANGE BETWEEN 0.5 PRECEDING AND CURRENT ROW",
                    "(CAST(1.0 AS DOUBLE)), (CAST(1.5 AS DOUBLE)), (CAST('NaN' AS DOUBLE)), (CAST('Infinity' AS "
                            + "DOUBLE)), (CAST(-1.0 AS DOUBLE))"));
        }

        @Test
        void testABoundPastTheInt64RangeIsAnOverflowAsInDuckDB() {
            failsWith(engine.execute("SELECT COUNT(*) OVER (ORDER BY x RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING) AS c "
                    + "FROM (VALUES (CAST(9223372036854775807 AS BIGINT)), (CAST(9223372036854775806 AS BIGINT))) "
                    + "v(x)"), Kind.INVALID, "integer overflow");
        }
    }

    /**
     * RANGE offsets over dates and times.
     */
    @Nested
    class RANGEOffsetsOverDatesAndTimes {

        private static final String DAYS = "(DATE '2024-01-01'), (DATE '2024-01-02'), (DATE '2024-01-04')";

        /**
         * Each row's COUNT(*) over {@code frame}, in the order of the key d.
         */
        private List<Object> counts(final String frame, final String values) {
            return rows("SELECT d, COUNT(*) OVER (ORDER BY d " + frame + ") AS c FROM (VALUES " + values + ") v(d) "
                    + "ORDER BY d NULLS LAST").stream().map(row -> row.get(1)).toList();
        }

        @Test
        void testANumberOverADATECountsDays() {
            assertEquals(List.of(1L, 2L, 1L), counts("RANGE BETWEEN 1 PRECEDING AND CURRENT ROW", DAYS));
        }

        @Test
        void testAnINTERVALOverADATEEitherDirection() {
            assertEquals(List.of(1L, 2L, 1L), counts("RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW", DAYS));
            assertEquals(List.of(2L, 2L, 1L), counts("RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY "
                    + "FOLLOWING", DAYS));
        }

        @Test
        void testAnHourUnderADATEKeyComparesAsATimestamp() {
            final var two = "(DATE '2024-01-01'), (DATE '2024-01-02')";
            assertEquals(List.of(1L, 1L), counts("RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW", two));
            assertEquals(List.of(1L, 1L), counts("RANGE BETWEEN CURRENT ROW AND INTERVAL 1 HOUR FOLLOWING", two));
        }

        @Test
        void testAnINTERVALOverATIMESTAMP() {
            assertEquals(List.of(1L, 2L, 1L), counts("RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW",
                    "(TIMESTAMP '2024-01-01 00:00:00'), (TIMESTAMP '2024-01-01 00:30:00'), (TIMESTAMP '2024-01-01 "
                            + "02:00:00')"));
        }

        @Test
        void testAMonthIsCalendarArithmeticClampedAtTheMonthEnd() {
            assertEquals(List.of(1L, 2L, 2L, 3L), counts("RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW",
                    "(DATE '2024-01-31'), (DATE '2024-02-29'), (DATE '2024-03-31'), (DATE '2024-03-01')"));
            assertEquals(List.of(1L, 2L, 3L), counts("RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW",
                    "(TIMESTAMP '2024-01-31 10:00:00'), (TIMESTAMP '2024-02-29 10:00:00'), (TIMESTAMP '2024-02-29 "
                            + "09:00:00')"));
        }

        @Test
        void testATIMEBoundWrappingMidnightStillHoldsTheRow() {
            assertEquals(List.of(1L, 2L, 1L), counts("RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW",
                    "(TIME '00:30:00'), (TIME '01:00:00'), (TIME '23:30:00')"));
            assertEquals(List.of(1L, 1L), counts("RANGE BETWEEN CURRENT ROW AND INTERVAL 1 HOUR FOLLOWING",
                    "(TIME '00:30:00'), (TIME '23:30:00')"));
        }

        @Test
        void testNULLDatesAreTheirOwnPeers() {
            assertEquals(List.of(1L, 2L, 2L, 2L), counts("RANGE BETWEEN INTERVAL 2 DAY PRECEDING AND CURRENT ROW",
                    "(DATE '2024-01-01'), (NULL), (DATE '2024-01-03'), (NULL)"));
        }

        @Test
        void testAnOffsetTheKeyCannotTakeOrANegativeINTERVALIsRefused() {
            final var cases = List.of(
                    List.of("RANGE BETWEEN 1 PRECEDING AND CURRENT ROW", "(TIMESTAMP '2024-01-01 00:00:00')",
                            "timestamp"),
                    List.of("RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW", "(1), (2)", "interval"),
                    List.of("RANGE BETWEEN INTERVAL '1 month -40 days' PRECEDING AND CURRENT ROW",
                            "(DATE '2024-01-01')", "must not be negative"));
            for (final var test : cases) {
                failsWith(engine.execute("SELECT COUNT(*) OVER (ORDER BY d " + test.getFirst() + ") AS c FROM (VALUES "
                        + test.get(1) + ") v(d)"), Kind.INVALID, test.get(2));
            }
        }
    }

    /**
     * Double SUM and AVG over moving frames.
     */
    @Nested
    class DoubleSUMAndAVGOverMovingFrames {

        private static final String BIG = "(1, 1e16), (2, 1.0e0), (3, 1.0e0)";

        /**
         * {@code function} of x over {@code frame} for each row, in the order of i.
         */
        private List<Object> values(final String function, final String frame, final String values) {
            return rows("SELECT i, " + function + "(x) OVER (ORDER BY i " + frame + ") AS s FROM (VALUES " + values
                    + ") v(i, x) ORDER BY i").stream().map(row -> row.get(1)).toList();
        }

        @Test
        void testAFrameSumsOnlyItsOwnRows() {
            final var current = "ROWS BETWEEN CURRENT ROW AND CURRENT ROW";
            assertEquals(List.of(1e16, 1.0, 1.0), values("SUM", current, BIG));
            assertEquals(List.of(1e16, 1.0, 1.0), values("AVG", current, BIG));
            assertEquals(Arrays.asList(1.0, 1.0, null), values("SUM", "ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING",
                    BIG));
        }

        @Test
        void testANaNOrAnInfinityReachesOnlyTheFramesHoldingIt() {
            final var frame = "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW";
            final var nan = values("SUM", frame, "(1, CAST('NaN' AS DOUBLE)), (2, 1.0e0), (3, 1.0e0)");
            assertTrue(Double.isNaN((Double) nan.getFirst()));
            assertTrue(Double.isNaN((Double) nan.get(1)));
            assertEquals(2.0, nan.get(2));
            assertEquals(List.of(Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, 2.0), values("AVG", frame,
                    "(1, CAST('Infinity' AS DOUBLE)), (2, 1.0e0), (3, 3.0e0)"));
        }

        @Test
        void testARANGEFrameMovingItsStartAndRunningFrames() {
            assertEquals(List.of(1e16, 1e16 + 1, 2.0), values("SUM", "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
                    BIG));
            // From the first row the sum is the running one: nothing subtracted.
            assertEquals(List.of(0.1, 0.1 + 0.2, 0.1 + 0.2 + 0.3), values("SUM", "ROWS BETWEEN UNBOUNDED PRECEDING "
                    + "AND CURRENT ROW", "(1, 0.1e0), (2, 0.2e0), (3, 0.3e0)"));
        }

        @Test
        void testIntegerAndDecimalSumsStayExact() {
            final var sums = values("SUM", "ROWS BETWEEN CURRENT ROW AND CURRENT ROW", "(1, CAST(9223372036854775807 "
                    + "AS BIGINT)), (2, CAST(1 AS BIGINT)), (3, CAST(1 AS BIGINT))");
            assertEquals(List.of("9223372036854775807", "1", "1"), sums.stream().map(String::valueOf).toList());
        }
    }
}
