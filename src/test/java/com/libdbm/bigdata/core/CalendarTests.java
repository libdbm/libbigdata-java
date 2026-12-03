package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Calendar;
import com.libdbm.bigdata.core.internal.Calendar.Part;
import com.libdbm.bigdata.core.internal.Calendar.Week;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the calendar arithmetic: shifts, ISO weeks, extract, truncate, differences, and formatting and parsing.
 */
class CalendarTests {

    private static Instant d(final int year, final int month, final int day) {
        return d(year, month, day, 0, 0, 0, 0);
    }

    private static Instant d(final int year, final int month, final int day, final int hour) {
        return d(year, month, day, hour, 0, 0, 0);
    }

    private static Instant d(final int year, final int month, final int day, final int hour, final int minute) {
        return d(year, month, day, hour, minute, 0, 0);
    }

    private static Instant d(final int year, final int month, final int day, final int hour, final int minute,
            final int second, final int micros) {
        return LocalDateTime.of(year, month, day, hour, minute, second, micros * 1000).toInstant(ZoneOffset.UTC);
    }

    private static Instant shift(final Instant at, final long months, final long days, final long micros) {
        return Calendar.shift(at, months, days, micros).value();
    }

    private static Optional<Instant> parse(final String text, final String pattern) {
        return Calendar.parse(text, pattern).value();
    }

    @Test
    void testShiftClampsTheDayToTheEndOfTheTargetMonth() {
        assertEquals(d(2024, 2, 29), shift(d(2024, 1, 31), 1, 0, 0));
        assertEquals(d(2023, 2, 28), shift(d(2023, 1, 31), 1, 0, 0));
        assertEquals(d(2025, 2, 28), shift(d(2024, 2, 29), 12, 0, 0));
        assertEquals(d(2024, 2, 29), shift(d(2024, 3, 31), -1, 0, 0));
        assertEquals(d(2022, 12, 15), shift(d(2024, 1, 15), -13, 0, 0));
    }

    @Test
    void testShiftAppliesMonthsThenDaysThenMicroseconds() {
        assertEquals(d(2024, 3, 1, 11), shift(d(2024, 1, 31, 10), 1, 1, 3600000000L));
        assertEquals(d(2024, 2, 29), shift(d(2024, 3, 1), 0, -1, 0));
    }

    @Test
    void testAShiftOutsideTheRangeIsAnErrorNotAWrappedDate() {
        for (final var pair : List.of(new long[]{0, 101000000}, new long[]{0, 200000000},
                new long[]{0, -9007199254740991L}, new long[]{3300000, 0}, new long[]{12 * 600000, 0},
                new long[]{-9007199254740991L, 0})) {
            final var result = Calendar.shift(d(2024, 1, 1), pair[0], pair[1], 0);
            assertEquals(Kind.INVALID, result.error().kind(), pair[0] + " months, " + pair[1] + " days");
        }
        assertEquals(d(273076, 10, 17), shift(d(2024, 1, 1), 0, 99000000, 0));
        assertEquals(d(1970, 1, 1, 23, 0, 0, 5), shift(d(1969, 12, 31, 23, 0, 0, 5), 0, 1, 0));
    }

    @Test
    void testShiftKeepsTheTimeOfDay() {
        assertEquals(d(2024, 2, 29, 10, 30, 5, 7), shift(d(2024, 1, 31, 10, 30, 5, 7), 1, 0, 0));
    }

    @Test
    void testISOWeeks() {
        assertEquals(new Week(2020, 53), Calendar.week(d(2020, 12, 31)));
        assertEquals(new Week(2020, 53), Calendar.week(d(2021, 1, 3)));
        assertEquals(new Week(2021, 1), Calendar.week(d(2021, 1, 4)));
        assertEquals(new Week(2024, 1), Calendar.week(d(2024, 1, 1)));
        assertEquals(new Week(2024, 1), Calendar.week(d(2024, 1, 7)));
        assertEquals(new Week(2025, 1), Calendar.week(d(2024, 12, 30)));
    }

    @Test
    void testExtract() {
        final var at = d(2024, 1, 7, 10, 20, 30, 456789); // a Sunday
        final Object[][] cases = {{Part.YEAR, 2024L}, {Part.QUARTER, 1L}, {Part.MONTH, 1L}, {Part.WEEK, 1L},
                {Part.DAY, 7L}, {Part.DAYOFWEEK, 0L}, {Part.ISODOW, 7L}, {Part.DAYOFYEAR, 7L}, {Part.HOUR, 10L},
                {Part.MINUTE, 20L}, {Part.SECOND, 30L}, {Part.MILLISECOND, 30456L}, {Part.MICROSECOND, 30456789L}};
        for (final var item : cases) {
            assertEquals(item[1], Calendar.extract((Part) item[0], at), item[0].toString());
        }
    }

    @Test
    void testEpochIsSecondsWithAFraction() {
        assertEquals(1704067201.5, Calendar.extract(Part.EPOCH, d(2024, 1, 1, 0, 0, 1, 500000)));
    }

    @Test
    void testTheDayOfTheYearAtALeapYearEnd() {
        assertEquals(366L, Calendar.extract(Part.DAYOFYEAR, d(2024, 12, 31)));
        assertEquals(2020L, Calendar.extract(Part.ISOYEAR, d(2021, 1, 3)));
    }

    @Test
    void testExtractOfATimeOfDay() {
        final var at = Duration.ofHours(13).plusMinutes(5).plusSeconds(9).plusNanos(250_000);
        assertEquals(13L, Calendar.extract(Part.HOUR, at).value());
        assertEquals(5L, Calendar.extract(Part.MINUTE, at).value());
        assertEquals(9L, Calendar.extract(Part.SECOND, at).value());
        assertEquals(9000L, Calendar.extract(Part.MILLISECOND, at).value());
        assertEquals(9000250L, Calendar.extract(Part.MICROSECOND, at).value());
        assertEquals(Kind.INVALID, Calendar.extract(Part.YEAR, at).error().kind());
    }

    @Test
    void testPartNamesAliasesAndPlurals() {
        assertEquals(Optional.of(Part.DAYOFWEEK), Part.of("DOW"));
        assertEquals(Optional.of(Part.DAYOFYEAR), Part.of("doy"));
        assertEquals(Optional.of(Part.DAY), Part.of("Days"));
        assertEquals(Optional.empty(), Part.of("fortnight"));
        assertTrue(Part.DAYOFYEAR.dated());
        assertFalse(Part.HOUR.dated());
    }

    @Test
    void testTruncate() {
        final var at = d(2024, 5, 17, 10, 59, 58, 123456); // a Friday
        final Object[][] cases = {{Part.YEAR, d(2024, 1, 1)}, {Part.QUARTER, d(2024, 4, 1)},
                {Part.MONTH, d(2024, 5, 1)}, {Part.WEEK, d(2024, 5, 13)}, {Part.DAY, d(2024, 5, 17)},
                {Part.HOUR, d(2024, 5, 17, 10)}, {Part.MINUTE, d(2024, 5, 17, 10, 59)},
                {Part.SECOND, d(2024, 5, 17, 10, 59, 58, 0)}, {Part.MILLISECOND, d(2024, 5, 17, 10, 59, 58, 123000)},
                {Part.MICROSECOND, at}};
        for (final var item : cases) {
            assertEquals(item[1], Calendar.truncate((Part) item[0], at).value(), item[0].toString());
        }
        assertEquals(Kind.INVALID, Calendar.truncate(Part.DAYOFWEEK, at).error().kind());
    }

    @Test
    void testASundayTruncatesToTheMondayBefore() {
        assertEquals(d(2024, 1, 1), Calendar.truncate(Part.WEEK, d(2024, 1, 7)).value());
    }

    @Test
    void testTruncateATimeOfDay() {
        assertEquals(Duration.ofHours(1).plusMinutes(2),
                Calendar.truncate(Part.MINUTE, Duration.ofHours(1).plusMinutes(2).plusSeconds(3)).value());
        assertEquals(Kind.INVALID, Calendar.truncate(Part.DAY, Duration.ZERO).error().kind());
    }

    @Test
    void testDifferenceCountsBoundariesAsDuckDB() {
        final Object[][] cases = {{Part.YEAR, d(2024, 12, 31), d(2025, 1, 1), 1L},
                {Part.QUARTER, d(2024, 3, 31), d(2024, 4, 1), 1L}, {Part.MONTH, d(2024, 1, 31), d(2024, 2, 1), 1L},
                {Part.DAY, d(2024, 1, 1, 23), d(2024, 1, 2, 1), 1L}, {Part.DAY, d(2024, 1, 10), d(2024, 1, 1), -9L},
                {Part.HOUR, d(2024, 1, 1, 10, 59), d(2024, 1, 1, 11, 1), 1L},
                {Part.MILLISECOND, d(2024, 1, 1, 0, 0, 0, 900), d(2024, 1, 1, 0, 0, 0, 1100), 1L},
                // Weeks are whole seven-day spans.
                {Part.WEEK, d(2024, 1, 7), d(2024, 1, 8), 0L}, {Part.WEEK, d(2024, 1, 1), d(2024, 1, 7), 0L},
                {Part.WEEK, d(2024, 1, 4), d(2024, 1, 11), 1L}, {Part.WEEK, d(2024, 1, 1), d(2024, 1, 14), 1L}};
        for (final var item : cases) {
            assertEquals(item[3], Calendar.difference((Part) item[0], (Instant) item[1], (Instant) item[2]).value(),
                    item[0] + " " + item[1] + " to " + item[2]);
        }
        assertEquals(Kind.INVALID, Calendar.difference(Part.DAYOFWEEK, d(2024, 1, 1), d(2024, 1, 2)).error().kind());
    }

    @Test
    void testDifferenceBefore1970() {
        assertEquals(1L, Calendar.difference(Part.HOUR, d(1969, 12, 31, 23, 30), d(1970, 1, 1, 0, 30)).value());
    }

    @Test
    void testWrapKeepsATimeOfDayWithinADay() {
        assertEquals(Duration.ofHours(1), Calendar.wrap(Duration.ofHours(23), 2 * 3600000000L));
        assertEquals(Duration.ofHours(23), Calendar.wrap(Duration.ofHours(1), -2 * 3600000000L));
    }

    @Test
    void testFormatEveryCode() {
        final var at = d(2024, 1, 7, 15, 4, 5, 123456);
        assertEquals("2024|24|01|07| 7|007|15|03|04|05|123456|PM|Sun|Sunday|Jan|January|7|0|01|2024|+0000|UTC|%",
                Calendar.format(at, "%Y|%y|%m|%d|%e|%j|%H|%I|%M|%S|%f|%p|%a|%A|%b|%B|%u|%w|%V|%G|%z|%Z|%%").value());
    }

    @Test
    void testFormatTwelveHourClockAtMidnightAndInTheMorning() {
        assertEquals("12 AM", Calendar.format(d(2024, 1, 7, 0, 4), "%I %p").value());
        assertEquals("03 AM", Calendar.format(d(2024, 1, 7, 3, 4), "%I %p").value());
    }

    @Test
    void testFormatAnUnknownCodeIsAnError() {
        assertEquals(Kind.INVALID, Calendar.format(d(2024, 1, 7), "%Q").error().kind());
        assertEquals(Optional.of("%Q"), Calendar.unknown("%Y-%Q"));
        assertEquals(Optional.empty(), Calendar.unknown("%Y-%m"));
    }

    @Test
    void testParseEachCodeBothWays() {
        final var pattern = "%Y-%m-%d %H:%M:%S.%f";
        final var at = d(2024, 1, 7, 15, 4, 5, 123);
        assertEquals(Optional.of(at), parse(Calendar.format(at, pattern).value(), pattern));
        assertEquals(Optional.of(d(2024, 1, 7, 15)), parse("07/Jan/2024 03PM", "%d/%b/%Y %I%p"));
        assertEquals(Optional.of(d(2024, 1, 7)), parse("Sunday, January 7 2024", "%A, %B %e %Y"));
        assertEquals(Optional.of(d(2024, 1, 7)), parse("2024-007", "%Y-%j"));
        assertEquals(Optional.of(d(2024, 1, 7)), parse("24-1-7", "%y-%m-%d"));
        assertEquals(Optional.of(d(2024, 1, 7, 10)), parse("2024-01-07T10:00:00Z", "%Y-%m-%dT%H:%M:%S%z"));
        assertEquals(Optional.of(d(2024, 1, 7, 10)), parse("2024-01-07 10:00 UTC", "%Y-%m-%d %H:%M %Z"));
        assertEquals(Optional.of(d(1900, 1, 1)), parse("12 AM", "%I %p"));
        assertEquals(Optional.of(d(2000, 1, 1)), parse("0", "%y"));
        assertEquals(Optional.of(d(2021, 1, 10)), parse("7 1 2021", "%u %V %G"));
        assertEquals(Optional.of(d(2021, 1, 3)), parse("0 53 2020", "%w %V %G"));
        assertEquals(Optional.of(d(2020, 12, 28)), parse("53 2020", "%V %G"));
        assertEquals(Optional.of(d(2024, 1, 7, 10, 0, 0, 500000)),
                parse("2024-01-07 10:00:00.5", "%Y-%m-%d %H:%M:%S.%f"));
    }

    @Test
    void testParseTextThatDoesNotMatchIsEmpty() {
        assertEquals(Optional.empty(), parse("nope", "%Y"));
        assertEquals(Optional.empty(), parse("2024-13-01", "%Y-%m-%d"));
        assertEquals(Optional.empty(), parse("2023-02-29", "%Y-%m-%d"));
        assertEquals(Optional.empty(), parse("2024-01-07 extra", "%Y-%m-%d"));
        assertEquals(Optional.empty(), parse("2024-01-07+0100", "%Y-%m-%d%z"));
        assertEquals(Optional.empty(), parse("53 2021", "%V %G"));
        assertEquals(Optional.empty(), parse("8 1 2021", "%u %V %G"));
        assertEquals(Optional.empty(), parse("0 1 2021", "%u %V %G"));
        assertEquals(Optional.empty(), parse("7 1 2021", "%w %V %G"));
    }

    @Test
    void testParseAnUnknownCodeIsAnError() {
        assertEquals(Kind.INVALID, Calendar.parse("x", "%Q").error().kind());
    }

    @Test
    void testIntervalsAndClocks() {
        assertEquals(Optional.of(new Interval(14, 0, 0)), Calendar.interval("1 year 2 months"));
        assertEquals(Optional.of(new Interval(0, 1, 9000000000L)), Calendar.interval("1 day 02:30:00"));
        assertEquals(Optional.of(new Interval(0, 0, -900000000L)), Calendar.interval("-00:15"));
        assertEquals(Optional.empty(), Calendar.interval("3 fortnights"));
        assertEquals(Optional.empty(), Calendar.interval(""));
        assertEquals(Optional.of(new Interval(0, 21, 0)), Calendar.span(3, "weeks"));
        assertEquals(Optional.empty(), Calendar.span(Long.MAX_VALUE, "years"));
        assertEquals(new Interval(-1, -2, -3), new Interval(1, 2, 3).negate().value());
        assertEquals(Optional.of(Duration.ofHours(9).plusMinutes(5).plusNanos(500_000)),
                Calendar.clock("9:05:00.0005"));
        assertEquals(Optional.empty(), Calendar.clock("24:00"));
        assertEquals("09:05:00", Calendar.clock(Duration.ofHours(9).plusMinutes(5), false));
        assertEquals("09:05:00.000000", Calendar.clock(Duration.ofHours(9).plusMinutes(5), true));
        assertEquals("09:05:00.0005", Calendar.clock(Duration.ofHours(9).plusMinutes(5).plusNanos(500_000), false));
        assertTrue(Calendar.daytime(Duration.ofHours(23)));
        assertFalse(Calendar.daytime(Duration.ofDays(1)));
        assertEquals(29, Calendar.length(2024, 2));
        assertEquals(d(2024, 2, 29), Calendar.last(d(2024, 2, 10, 5)));
    }

    @Test
    void testIsoIsTheISO8601Form() {
        // Captured from a reference ISO 8601 formatter on UTC times.
        assertEquals("2024-01-01T10:00:00.000Z", Calendar.iso(Instant.parse("2024-01-01T10:00:00Z")));
        assertEquals("2024-01-01T10:00:00.000123Z", Calendar.iso(Instant.parse("2024-01-01T10:00:00.000123Z")));
        assertEquals("2024-01-01T10:00:00.005123Z", Calendar.iso(Instant.parse("2024-01-01T10:00:00.005123Z")));
        assertEquals("0001-02-03T00:00:00.000Z", Calendar.iso(Instant.parse("0001-02-03T00:00:00Z")));
        assertEquals("+012345-01-01T00:00:00.000Z", Calendar.iso(Instant.parse("+12345-01-01T00:00:00Z")));
        assertEquals("-0005-01-01T00:00:00.000Z", Calendar.iso(Instant.parse("-0005-01-01T00:00:00Z")));
    }
}
