package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Calendar parts: interval normalization, DuckDB's part names and aliases, decade to julian,
 * interval text with short and plural units, and the AM and PM markers.
 */
class CalendarPartsTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = JoinTests.correctness(EngineOptions.defaults());
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testIntervalsNormalizeDaysIntoMonths() {
        assertEquals(List.of(List.of(true, true)), JoinTests.values(engine, "SELECT INTERVAL '29 days' + "
                + "INTERVAL '24 hours' = INTERVAL '1 month', INTERVAL '29 days 25 hours' > INTERVAL '1 month'"));
        assertEquals(List.of(List.of(1L)), JoinTests.values(engine, "SELECT COUNT(DISTINCT x) FROM (VALUES "
                + "(INTERVAL '29 days' + INTERVAL '24 hours'), (INTERVAL '1 month')) v(x)"));
    }

    @Test
    void testDuckDBsPartAliases() {
        final var at = "TIMESTAMP '2024-05-06 07:08:09.5'";
        assertEquals(List.of(List.of(2024L, 5L, 6L, 7L, 8L, 9L, 9500L, 9500000L, 19L, 1L, 6L)),
                JoinTests.values(engine, "SELECT date_part('y', " + at + "), date_part('mon', " + at
                        + "), date_part('d', " + at + "), date_part('h', " + at + "), date_part('min', " + at
                        + "), date_part('s', " + at + "), date_part('ms', " + at + "), date_part('us', " + at
                        + "), date_part('w', " + at + "), date_part('weekday', " + at + "), date_part('dayofmonth', "
                        + at + ")"));
    }

    @Test
    void testDecadeCenturyMillenniumYearweekAndJulian() {
        assertEquals(List.of(List.of(202L, 21L, 3L, 202419L, 2460437.5, 1L, 2L)),
                JoinTests.values(engine, "SELECT date_part('decade', DATE '2024-05-06'), "
                        + "date_part('century', DATE '2024-05-06'), "
                        + "date_part('millennium', DATE '2024-05-06'), "
                        + "date_part('yearweek', DATE '2024-05-06'), "
                        + "date_part('julian', TIMESTAMP '2024-05-06 12:00:00'), "
                        + "date_part('century', DATE '0100-01-01'), "
                        + "date_part('century', DATE '0101-01-01')"));
        assertEquals(List.of(List.of(Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("2000-01-01T00:00:00Z"),
                2L, 2L)), JoinTests.values(engine,
                        "SELECT date_trunc('decade', DATE '2024-05-06'), "
                                + "date_trunc('century', DATE '2024-05-06'), "
                                + "date_diff('decade', DATE '2001-01-01', DATE '2024-05-06'), "
                                + "date_part('decade', INTERVAL '25 years')"));
    }

    @Test
    void testIntervalTextWithShortAndPluralUnits() {
        assertEquals(List.of(List.of(new Interval(0, 0, 182_000_000L))),
                JoinTests.values(engine, "SELECT CAST('3 mins 2 secs' AS INTERVAL)"));
        assertEquals(List.of(List.of(new Interval(120, 0, 0))),
                JoinTests.values(engine, "SELECT CAST('1 decade' AS INTERVAL)"));
    }

    @Test
    void testAnAMOrPMMarkerReadsA12HourClock() {
        failsWith(engine.execute("SELECT strptime('13:30 PM', '%H:%M %p')"), Kind.INVALID);
        assertEquals(List.of(List.of(Instant.parse("1900-01-01T00:30:00Z"))),
                JoinTests.values(engine, "SELECT strptime('12:30 AM', '%I:%M %p')"));
    }

    /**
     * The decade, century and millennium parts before year 1, on intervals, and where they do not apply; DATE_TRUNC
     * and DATE_DIFF of them before year 1 give DuckDB 1.5.5's answers.
     */
    @Test
    void testTheNewPartsBeforeYearOneOnIntervalsAndWhereTheyDoNotApply() {
        assertEquals(List.of(List.of(-2L, -1L, -1L, Instant.parse("0000-01-01T00:00:00Z"),
                Instant.parse("-0010-01-01T00:00:00Z"))), JoinTests.values(engine,
                        "SELECT date_part('millennium', "
                                + "DATE '-1001-05-06'), date_part('century', DATE '-0001-05-06'), date_part('decade', "
                                + "DATE '-0015-05-06'), date_trunc('millennium', DATE '-0015-05-06'), date_trunc('decade', "
                                + "DATE '-0015-05-06')"));
        assertEquals(List.of(List.of(2L, 1L, 2440587.75, 202053L)), JoinTests.values(engine, "SELECT "
                + "date_diff('millennium', DATE '-0001-01-01', DATE '2024-05-06'), date_diff('century', "
                + "DATE '1999-01-01', DATE '2024-05-06'), date_part('julian', TIMESTAMP '1969-12-31 18:00:00'), "
                + "date_part('yearweek', DATE '2021-01-03')"));
        // DATE_TRUNC and DATE_DIFF truncate the year toward zero, as DuckDB does.
        assertEquals(List.of(List.of(Instant.parse("-0100-01-01T00:00:00Z"), 1L, 1L)), JoinTests.values(engine,
                "SELECT date_trunc('century', DATE '-0150-05-06'), date_diff('decade', DATE '-0015-01-01', "
                        + "DATE '0001-01-01'), date_diff('century', DATE '-0150-01-01', DATE '0001-01-01')"));
        assertEquals(List.of(List.of(-37000801.5, -2L, -1L, -30500000L, 25L)), JoinTests.values(engine, "SELECT "
                + "date_part('epoch', INTERVAL '-14 months -3 days -00:00:01.5'), date_part('month', "
                + "INTERVAL '-14 months'), date_part('quarter', INTERVAL '-7 months'), date_part('microsecond', "
                + "INTERVAL '-90.5 seconds'), date_part('millennium', INTERVAL '25000 years')"));
        assertEquals(List.of(List.of(new Interval(14_760, 0, 5_002L), new Interval(0, 0, 60_000_000L),
                new Interval(24_000, 0, 0))), JoinTests.values(engine,
                        "SELECT CAST('2 centuries 1 millennium "
                                + "3 decs 5 ms 2 us' AS INTERVAL), INTERVAL '1 m', INTERVAL '2 mils'"));
        failsWith(engine.execute("SELECT date_trunc('decade', INTERVAL '1 day')"), Kind.INVALID,
                "DATE_TRUNC takes a DATE, TIMESTAMP or TIME, not interval");
        failsWith(engine.execute("SELECT date_part('week', INTERVAL '1 day')"), Kind.INVALID,
                "DATE_PART: a interval has no week");
        failsWith(engine.execute("SELECT date_part('julian', TIME '01:00:00')"), Kind.INVALID,
                "DATE_PART: a time has no julian");
        failsWith(engine.execute("SELECT date_diff('julian', DATE '2001-01-01', DATE '2024-05-06')"), Kind.INVALID,
                "DATE_DIFF cannot count julian boundaries");
        failsWith(engine.execute("SELECT date_trunc('yearweek', DATE '2024-05-06')"), Kind.INVALID,
                "DATE_TRUNC cannot truncate to yearweek");
    }

    /**
     * An hour outside 1 to 12 beside an AM or PM marker does not parse; 12 AM is midnight.
     */
    @Test
    void testAnHourOutside1To12BesideAMarkerIsInvalid() {
        failsWith(engine.execute("SELECT strptime('00:30 AM', '%H:%M %p')"), Kind.INVALID,
                "STRPTIME: '00:30 AM' does not match '%H:%M %p'");
        assertEquals(List.of(List.of(Instant.parse("1900-01-01T00:30:00Z"), Instant.parse("1900-01-01T23:30:00Z"))),
                JoinTests.values(engine, "SELECT strptime('12:30 AM', '%H:%M %p') AS a, "
                        + "strptime('11:30 PM', '%H:%M %p') AS b"));
    }
}
