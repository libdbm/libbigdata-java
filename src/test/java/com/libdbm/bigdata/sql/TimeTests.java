package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Dates and times: TIME, extract and truncate, intervals and arithmetic, current time and construction, format and
 * parse, and TIME in text formats, with their error messages word for word.
 */
class TimeTests {

    private static final String AT = "TIMESTAMP '2024-01-07 10:20:30.456789'";
    private static final String MIDNIGHT = "TIMESTAMP '2024-01-01 00:00'";
    private static final String FORMATTED = "TIMESTAMP '2024-01-07 15:04:05.123456'";

    private SQLEngine engine;

    @TempDir
    private Path directory;

    private static Duration hm(final int h, final int m) {
        return hm(h, m, 0, 0);
    }

    private static Duration hm(final int h, final int m, final int s, final int us) {
        return Duration.ofHours(h).plusMinutes(m).plusSeconds(s).plus(us, ChronoUnit.MICROS);
    }

    private static Instant utc(final int... parts) {
        final var p = Arrays.copyOf(parts, 8);
        return LocalDateTime.of(p[0], Math.max(p[1], 1), Math.max(p[2], 1), p[3], p[4], p[5], p[6] * 1_000_000
                + p[7] * 1_000).toInstant(ZoneOffset.UTC);
    }

    /**
     * A table of {@code id} and a TIME column {@code t}.
     */
    private static Table times(final List<Duration> values) {
        final var ids = new ArrayList<Long>();
        for (var i = 0; i < values.size(); i++) {
            ids.add((long) i);
        }
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, ids, false)),
                ok(ListColumn.of("t", DataType.TIME, values, true))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("t", DataType.TIME)))));
    }

    private static List<Object> first(final Table table) {
        final var out = new ArrayList<Object>();
        for (final var column : table.columns()) {
            out.add(column.value(0));
        }
        return out;
    }

    private static List<DataType> types(final Table table) {
        return table.schema().fields().stream().map(Field::type).toList();
    }

    private static Set<Object> distinct(final Table table) {
        final var out = new HashSet<Object>();
        for (final Column column : table.columns()) {
            out.addAll(column.values());
        }
        return out;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("clock", times(Arrays.asList(hm(9, 15), hm(10, 30), null, hm(23, 59, 59, 999_999),
                hm(10, 30)))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    private List<Object> column(final String sql) {
        return query(sql).columns().getFirst().values();
    }

    // TIME

    private Object value(final String expression) {
        final var values = column("SELECT " + expression + " AS v");
        assertEquals(1, values.size(), expression);
        return values.getFirst();
    }

    @Test
    void testALiteralIsATimeOfDay() {
        assertEquals(List.of(hm(10, 30)), column("SELECT TIME '10:30' AS t"));
        assertEquals(List.of(hm(10, 30, 15, 500_000)), column("SELECT TIME '10:30:15.5' AS t"));
    }

    @Test
    void testAMalformedLiteralIsAParseError() {
        for (final var text : List.of("25:00", "10:60", "noon", "10")) {
            failsWith(engine.execute("SELECT TIME '" + text + "' AS t"), Kind.INVALID);
        }
    }

    @Test
    void testCASTFromTextFromATimestampAndToText() {
        assertEquals(List.of(hm(7, 5, 9, 0)), column("SELECT CAST('7:05:09' AS TIME) AS t"));
        // CAST failures are INVALID.
        failsWith(engine.execute("SELECT CAST('nope' AS TIME) AS t"), Kind.INVALID, "Could not convert 'nope' to time");
        assertEquals(List.of(hm(10, 30, 1, 250_000)),
                column("SELECT CAST(TIMESTAMP '2024-01-07 10:30:01.25' AS TIME) AS t"));
        assertEquals(List.of("10:30:00"), column("SELECT CAST(TIME '10:30' AS VARCHAR) AS s"));
        assertEquals(List.of("10:30:00.5"), column("SELECT CAST(TIME '10:30:00.5' AS VARCHAR) AS s"));
    }

    @Test
    void testComparesWithAStringLiteral() {
        assertEquals(List.of(1L, 3L, 4L), column("SELECT id FROM clock WHERE t > '10:00' ORDER BY id"));
        assertEquals(List.of(1L, 4L), column("SELECT id FROM clock WHERE t = '10:30' ORDER BY id"));
        failsWith(engine.execute("SELECT id FROM clock WHERE t > 'later'"), Kind.INVALID,
                "Cannot compare a time with 'later'");
    }

    // extract and truncate

    @Test
    void testSortsAndGroups() {
        assertEquals(Arrays.asList(hm(9, 15), hm(10, 30), hm(10, 30), hm(23, 59, 59, 999_999), null),
                column("SELECT t FROM clock ORDER BY t"));
        final var groups = query("SELECT t, COUNT(*) AS n FROM clock GROUP BY t ORDER BY t");
        assertEquals(List.of(1L, 2L, 1L, 1L), groups.column("n").value().orElseThrow().values());
    }

    @Test
    void testEXTRACTAndDATEPARTTakeEachPartOfATimestamp() {
        final Object[][] parts = {{"year", 2024L}, {"isoyear", 2024L}, {"quarter", 1L}, {"month", 1L},
                {"week", 1L}, {"day", 7L}, {"dayofweek", 0L}, {"dow", 0L}, {"isodow", 7L}, {"dayofyear", 7L},
                {"doy", 7L}, {"hour", 10L}, {"minute", 20L}, {"second", 30L}, {"millisecond", 30456L},
                {"microsecond", 30456789L}, {"epoch", 1704622830.456789}};
        for (final var part : parts) {
            assertEquals(List.of(part[1]), column("SELECT EXTRACT(" + part[0] + " FROM " + AT + ") AS v"),
                    (String) part[0]);
            assertEquals(List.of(part[1]), column("SELECT DATE_PART('" + part[0] + "', " + AT + ") AS v"),
                    (String) part[0]);
        }
    }

    @Test
    void testTheShorthands() {
        final Object[][] names = {{"YEAR", 2024L}, {"QUARTER", 1L}, {"MONTH", 1L}, {"DAY", 7L}, {"HOUR", 10L},
                {"MINUTE", 20L}, {"SECOND", 30L}, {"DAYOFWEEK", 0L}, {"DAYOFYEAR", 7L}, {"WEEK", 1L}};
        for (final var name : names) {
            assertEquals(List.of(name[1]), column("SELECT " + name[0] + "(" + AT + ") AS v"), (String) name[0]);
        }
    }

    @Test
    void testOfADateAndOfATime() {
        assertEquals(List.of(5L), column("SELECT EXTRACT(month FROM DATE '2024-05-17') AS v"));
        assertEquals(List.of(86400.0), column("SELECT EXTRACT(epoch FROM DATE '1970-01-02') AS v"));
        assertEquals(Arrays.asList(9L, 10L, null, 23L, 10L), column("SELECT HOUR(t) AS v FROM clock ORDER BY id"));
        assertEquals(List.of(60.5), column("SELECT EXTRACT(epoch FROM TIME '00:01:00.5') AS v"));
    }

    @Test
    void testDATETRUNCKeepsTheTypeOfItsArgument() {
        final var result = query("SELECT DATE_TRUNC('month', " + AT + ") AS a, DATE_TRUNC(week, DATE '2024-01-07') "
                + "AS b, DATE_TRUNC('minute', TIME '10:20:30') AS c");
        assertEquals(List.of(DataType.TIMESTAMP, DataType.DATE, DataType.TIME), types(result));
        assertEquals(List.of(utc(2024, 1), utc(2024, 1, 1), hm(10, 20)), first(result));
    }

    @Test
    void testNULLGivesNULL() {
        assertEquals(Collections.singletonList((Object) null), column("SELECT EXTRACT(year FROM NULL) AS v"));
        assertEquals(Collections.singletonList((Object) null), column("SELECT DATE_TRUNC('day', NULL) AS v"));
    }

    /**
     * A table {@code none} with no rows, so only planning can fail.
     */
    private void none() {
        ok(engine.register("none", ok(Table.of("none", List.of(
                ok(ListColumn.of("ts", DataType.TIMESTAMP, List.of(), true)),
                ok(ListColumn.of("d", DataType.DATE, List.of(), true)),
                ok(ListColumn.of("t", DataType.TIME, List.of(), true)),
                ok(StringColumn.of("s", List.of(), true))),
                new Schema(List.of(Field.of("ts", DataType.TIMESTAMP), Field.of("d", DataType.DATE),
                        Field.of("t", DataType.TIME), Field.of("s", DataType.STRING)))))));
    }

    // intervals and arithmetic

    @Test
    void testAPartThatIsUnknownOrThatTheTypeLacksIsInvalidWhenPlanning() {
        none();
        final String[][] cases = {{"DATE_PART('fortnight', ts)", "Unknown part \"fortnight\""},
                {"EXTRACT(hour FROM d)", "a date has no hour"}, {"EXTRACT(year FROM t)", "a time has no year"},
                {"DATE_TRUNC('dow', ts)", "cannot truncate to dayofweek"},
                {"DATE_TRUNC('hour', d)", "a date has no hour"},
                {"DATE_TRUNC('month', t)", "a time has no month"},
                {"YEAR(s)", "takes a DATE, TIMESTAMP or TIME, not string"}, {"YEAR()", "takes 1 argument, not 0"},
                {"DATE_PART(1, ts)", "must be a string literal"},
                // A bare word is the part's name, as in DATE_TRUNC(month, x).
                {"DATE_PART(q, ts)", "Unknown part \"q\""}};
        for (final var each : cases) {
            failsWith(engine.execute("SELECT " + each[0] + " AS v FROM none"), Kind.INVALID, each[1]);
        }
    }

    @Test
    void testAnIntervalLiteralInEachForm() {
        final Object[][] literals = {{"INTERVAL '3 days'", utc(2024, 1, 4)}, {"INTERVAL 3 DAY", utc(2024, 1, 4)},
                {"INTERVAL '3' DAYS", utc(2024, 1, 4)}, {"INTERVAL '1 year 2 months'", utc(2025, 3, 1)},
                {"INTERVAL '90 minutes'", utc(2024, 1, 1, 1, 30)},
                {"INTERVAL '1 day 02:30:00'", utc(2024, 1, 2, 2, 30)},
                {"INTERVAL '2 weeks -1 day'", utc(2024, 1, 14)}, {"INTERVAL '1 quarter'", utc(2024, 4, 1)},
                {"INTERVAL '-00:15'", utc(2023, 12, 31, 23, 45)},
                {"INTERVAL '5 milliseconds 7 microseconds'", utc(2024, 1, 1, 0, 0, 0, 5, 7)}};
        for (final var literal : literals) {
            assertEquals(literal[1], value(MIDNIGHT + " + " + literal[0]), (String) literal[0]);
        }
    }

    @Test
    void testAMalformedIntervalLiteralIsAParseError() {
        for (final var literal : List.of("INTERVAL '3 fortnights'", "INTERVAL 3", "INTERVAL '1 day 02:30 03:00'",
                "INTERVAL ''", "INTERVAL 'x' DAY")) {
            failsWith(engine.execute("SELECT " + MIDNIGHT + " + " + literal + " AS v"), Kind.INVALID);
        }
    }

    @Test
    void testAnIntervalIsAValueAMeaninglessUseIsInvalid() {
        final var result = query("SELECT INTERVAL '1 day' AS a, CAST(INTERVAL '1 day' AS VARCHAR) AS b, "
                + "INTERVAL '1 day' + INTERVAL '1 day' AS c");
        assertEquals(List.of("1 day", "1 day", "2 days"), first(result).stream().map(String::valueOf).toList());
        final String[][] cases = {{"SELECT id FROM clock WHERE t > INTERVAL '1 hour'", "Cannot compare"},
                {"SELECT INTERVAL '1 day' - DATE '2024-01-01' AS v", "Cannot apply - to interval and date"},
                {"SELECT " + MIDNIGHT + " * INTERVAL '1 day' AS v", "Cannot apply * to timestamp and interval"}};
        for (final var each : cases) {
            failsWith(engine.execute(each[0]), Kind.INVALID, each[1]);
        }
    }

    @Test
    void testTheArithmeticTable() {
        final Object[][] table = {{"DATE '2024-01-01' + 31", DataType.DATE, utc(2024, 2)},
                {"31 + DATE '2024-01-01'", DataType.DATE, utc(2024, 2)},
                {"DATE '2024-03-01' - 1", DataType.DATE, utc(2024, 2, 29)},
                {"DATE '2024-03-01' - DATE '2023-03-01'", DataType.INT64, 366L},
                {"DATE '2024-01-01' - DATE '2024-03-01'", DataType.INT64, -60L},
                {"DATE '2024-01-31' + INTERVAL '1 month 1 day'", DataType.DATE, utc(2024, 3)},
                {"DATE '2024-01-01' + INTERVAL '36 hours'", DataType.TIMESTAMP, utc(2024, 1, 2, 12)},
                {"TIMESTAMP '2024-01-31 10:00' + INTERVAL '1 month 1 day 01:00'", DataType.TIMESTAMP,
                        utc(2024, 3, 1, 11)},
                {"TIMESTAMP '2024-03-31 10:00' - INTERVAL 1 MONTH", DataType.TIMESTAMP, utc(2024, 2, 29, 10)},
                {"TIME '23:00' + INTERVAL '2 hours'", DataType.TIME, hm(1, 0)},
                {"TIME '01:00' - INTERVAL '90 minutes'", DataType.TIME, hm(23, 30)},
                {"DATE '2024-01-07' + TIME '10:30'", DataType.TIMESTAMP, utc(2024, 1, 7, 10, 30)},
                {"TIME '10:30' + DATE '2024-01-07'", DataType.TIMESTAMP, utc(2024, 1, 7, 10, 30)},
                {"DATE '2024-01-01' + NULL", DataType.DATE, null}};
        for (final var row : table) {
            final var outcome = query("SELECT " + row[0] + " AS v");
            assertEquals(List.of(row[1]), types(outcome), (String) row[0]);
            assertEquals(row[2], outcome.columns().getFirst().value(0), (String) row[0]);
        }
    }

    @Test
    void testMonthsClampToTheEndOfTheTargetMonth() {
        final Object[][] cases = {{"DATE '2024-01-31' + INTERVAL 1 MONTH", utc(2024, 2, 29)},
                {"DATE '2023-01-31' + INTERVAL 1 MONTH", utc(2023, 2, 28)},
                {"DATE '2024-02-29' + INTERVAL 1 YEAR", utc(2025, 2, 28)},
                {"DATE '2024-03-31' - INTERVAL 1 MONTH", utc(2024, 2, 29)},
                {"DATE_SUB(DATE '2024-05-31', INTERVAL '1 quarter')", utc(2024, 2, 29)},
                {"DATE_ADD(DATE '2024-01-31', INTERVAL 13 MONTHS)", utc(2025, 2, 28)}};
        for (final var each : cases) {
            assertEquals(each[1], value((String) each[0]), (String) each[0]);
        }
    }

    @Test
    void testOverAColumn() {
        assertEquals(Arrays.asList(hm(9, 45), hm(11, 0), null, hm(0, 29, 59, 999_999), hm(11, 0)),
                column("SELECT t + INTERVAL '30 minutes' AS v FROM clock ORDER BY id"));
    }

    @Test
    void testCombinationsWithoutAMeaningAreInvalid() {
        final String[][] cases = {{"TIME '10:00' - TIME '09:00'", "use DATE_DIFF(part, start, end)"},
                {"TIME '10:00' + INTERVAL '1 day'", "not by months or days"},
                {"DATE '2024-01-01' * 2", "Cannot apply multiply to date and int"},
                {"DATE '2024-01-01' + DATE '2024-01-01'", "Cannot apply add"},
                {MIDNIGHT + " + 1", "Cannot apply add to timestamp"},
                {"1 - DATE '2024-01-01'", "Cannot apply subtract"},
                {"DATE_ADD(DATE '2024-01-01', 1)", "and an INTERVAL literal"},
                // The message for a wrong argument count.
                {"DATE_ADD(DATE '2024-01-01')", "DATE_ADD takes 2 arguments, not 1"},
                {"DATE_SUB(DATE '2024-01-01', INTERVAL 1 DAY, 1)", "DATE_SUB takes 2 arguments, not 3"},
                {"DATE_ADD()", "DATE_ADD takes 2 arguments, not 0"},
                {"DATE_ADD('2024-01-01', INTERVAL 1 DAY)", "not string"}};
        for (final var each : cases) {
            failsWith(engine.execute("SELECT " + each[0] + " AS v"), Kind.INVALID, each[1]);
        }
    }

    @Test
    void testAResultOutsideTheRangeFailsAsOverflowDoes() {
        for (final var expression : List.of("DATE '2024-01-01' + 1000000000", "DATE '2024-01-01' + 100000000000",
                MIDNIGHT + " + INTERVAL '3000000 years'", MIDNIGHT + " + INTERVAL '106751991 days'")) {
            failsWith(engine.execute("SELECT " + expression + " AS v"), Kind.INVALID, "overflow");
        }
    }

    // current time and construction

    @Test
    void testDATEDIFFCountsBoundariesAndLASTDAY() {
        final Object[][] cases = {{"DATE_DIFF('month', DATE '2024-01-31', DATE '2024-02-01')", 1L},
                {"DATEDIFF(year, DATE '2024-12-31', DATE '2025-01-01')", 1L},
                {"DATE_DIFF('day', " + MIDNIGHT + ", TIMESTAMP '2023-12-25 23:00')", -7L},
                {"DATE_DIFF('week', DATE '2024-01-01', DATE '2024-01-14')", 1L},
                {"DATE_DIFF('hour', TIME '10:59', TIME '11:01')", 1L},
                {"DATE_DIFF('day', DATE '2024-01-01', " + MIDNIGHT + ")", 0L},
                {"DATE_DIFF('day', NULL, " + MIDNIGHT + ")", null},
                {"LAST_DAY(DATE '2024-02-10')", utc(2024, 2, 29)},
                {"LAST_DAY(TIMESTAMP '2023-02-10 10:00')", utc(2023, 2, 28)}};
        for (final var each : cases) {
            assertEquals(each[1], value((String) each[0]), (String) each[0]);
        }
        final String[][] refused = {
                {"DATE_DIFF('dow', DATE '2024-01-01', DATE '2024-01-02')", "cannot count dayofweek"},
                {"DATE_DIFF('day', TIME '10:00', TIME '11:00')", "cannot count day"},
                {"DATE_DIFF('day', TIME '10:00', DATE '2024-01-01')", "two DATEs or TIMESTAMPs"},
                {"LAST_DAY(TIME '10:00')", "LAST_DAY takes a DATE or TIMESTAMP"}};
        for (final var each : refused) {
            failsWith(engine.execute("SELECT " + each[0] + " AS v"), Kind.INVALID, each[1]);
        }
    }

    @Test
    void testTheCurrentTimeFunctionsGiveTheClockInUTC() {
        final var at = utc(2024, 1, 7, 10, 30, 15, 250);
        try (var fixed = ok(SQLEngine.open(EngineOptions.builder().clock(Clock.fixed(at, ZoneId.of("Asia/Tokyo")))
                .build()))) {
            final var result = ok(fixed.execute("SELECT CURRENT_DATE AS a, CURRENT_TIMESTAMP AS b, CURRENT_TIME AS c, "
                    + "NOW() AS d"));
            assertEquals(List.of(DataType.DATE, DataType.TIMESTAMP, DataType.TIME, DataType.TIMESTAMP),
                    types(result));
            assertEquals(List.of(utc(2024, 1, 7), at, hm(10, 30, 15, 250_000), at), first(result));
        }
    }

    @Test
    void testTheClockIsReadOncePerStatement() {
        try (var ticking = ok(SQLEngine.open(EngineOptions.builder().clock(new Ticking()).build()))) {
            ok(ticking.register("clock", times(List.of(hm(1, 0), hm(2, 0), hm(3, 0)))));
            final var sql = "WITH w AS (SELECT NOW() AS n FROM clock) "
                    + "SELECT CURRENT_TIMESTAMP AS a, NOW() AS b, n AS c, m AS d FROM w "
                    + "JOIN (SELECT NOW() AS m FROM clock) x ON n = m WHERE CURRENT_TIMESTAMP = n";
            final var first = ok(ticking.execute(sql));
            assertEquals(9, first.size());
            assertEquals(Set.of(utc(2024)), distinct(first));
            try (var streamed = ticking.stream(sql)) {
                assertEquals(Set.of(utc(2024, 1, 1, 0, 0, 1)), distinct(ok(streamed.findFirst().orElseThrow())));
            }
        }
    }

    @Test
    void testMAKEDATEMAKETIMESTAMPMAKETIMEEPOCHAndTOTIMESTAMP() {
        final Object[][] cases = {{"MAKE_DATE(2024, 2, 29)", utc(2024, 2, 29)},
                {"MAKE_DATE(-44, 3, 15)", utc(-44, 3, 15)},
                {"MAKE_TIMESTAMP(2024, 1, 7, 10, 30, 15.25)", utc(2024, 1, 7, 10, 30, 15, 250)},
                {"MAKE_TIMESTAMP(2024, 1, 7, 10, 30, 15)", utc(2024, 1, 7, 10, 30, 15)},
                {"MAKE_TIME(23, 59, 59.999999)", hm(23, 59, 59, 999_999)}, {"MAKE_TIME(0, 0, 0)", hm(0, 0)},
                {"MAKE_DATE(2024, NULL, 1)", null}, {"EPOCH(TIMESTAMP '1970-01-01 00:00:01.5')", 1.5},
                {"EPOCH(DATE '1969-12-31')", -86400.0}, {"EPOCH_MS(DATE '1970-01-02')", 86_400_000L},
                {"EPOCH_MS(TIMESTAMP '2024-01-07 10:30:15.25')", 1_704_623_415_250L},
                {"TO_TIMESTAMP(1.5)", utc(1970, 1, 1, 0, 0, 1, 500)}, {"TO_TIMESTAMP(-86400)", utc(1969, 12, 31)},
                {"EPOCH(NULL)", null}};
        for (final var each : cases) {
            assertEquals(each[1], value((String) each[0]), (String) each[0]);
        }
    }

    @Test
    void testAComponentOutOfRangeIsInvalid() {
        for (final var expression : List.of("MAKE_DATE(2024, 13, 1)", "MAKE_DATE(2023, 2, 29)",
                "MAKE_DATE(2024, 1, 0)", "MAKE_DATE(2024.5, 1, 1)", "MAKE_DATE(300000, 1, 1)", "MAKE_TIME(24, 0, 0)",
                "MAKE_TIME(10, 60, 0)", "MAKE_TIME(10, 0, 60)", "MAKE_TIME(10, 0, -1)",
                "MAKE_TIMESTAMP(2024, 1, 1, 10, 0, 61)", "TO_TIMESTAMP(1e20)", "TO_TIMESTAMP(1e308)")) {
            failsWith(engine.execute("SELECT " + expression + " AS v"), Kind.INVALID);
        }
    }

    @Test
    void testWrongArgumentsAreInvalidWhenPlanning() {
        final String[][] cases = {{"MAKE_DATE('2024', 1, 1)", "MAKE_DATE takes numbers, not string"},
                {"MAKE_TIME(1, 2)", "MAKE_TIME takes 3 arguments, not 2"}, {"NOW(1)", "NOW takes 0 arguments, not 1"},
                {"EPOCH(TIME '10:00')", "EPOCH takes a DATE or TIMESTAMP, not time"},
                {"EPOCH_MS(1)", "EPOCH_MS takes a DATE or TIMESTAMP, not int"}};
        for (final var each : cases) {
            failsWith(engine.execute("SELECT " + each[0] + " AS v"), Kind.INVALID, each[1]);
        }
    }

    @Test
    void testARowErrorKeepsItsMessage() {
        final var overflow = "date overflow: the result is outside the range of a DATE or TIMESTAMP";
        final String[][] cases = {{"MAKE_DATE(2024, 13, 1)", "MAKE_DATE(2024, 13, 1) is not a date"},
                {"MAKE_DATE(2024.5, 1, 1)", "MAKE_DATE(2024.5, 1, 1): 2024.5 is not a whole number"},
                {"MAKE_TIME(10, 0, -1)", "MAKE_TIME(10, 0, -1) is not a time of day"},
                {"MAKE_TIMESTAMP(2024, 1, 1, 10, 0, 61)", "MAKE_TIMESTAMP(2024, 1, 1, 10, 0, 61) is not a time of day"},
                {"TO_TIMESTAMP(1e20)", overflow}, {"DATE '2024-01-01' + 1000000000", overflow},
                {MIDNIGHT + " + INTERVAL '3000000 years'", overflow},
                {"STRPTIME('2024-13-01', '%Y-%m-%d')", "STRPTIME: '2024-13-01' does not match '%Y-%m-%d'"},
                {"STRFTIME(" + MIDNIGHT + ", '%')", "Unknown format code % in '%'"}};
        for (final var each : cases) {
            assertEquals(each[1], failsWith(engine.execute("SELECT " + each[0] + " AS v"), Kind.INVALID).message(),
                    each[0]);
        }
    }

    @Test
    void testEdgesAreAnswered() {
        final Object[][] cases = {{"MAKE_TIMESTAMP(2024, 1, 1, 23, 59, 59.9999999)", utc(2024, 1, 2)},
                {"MAKE_TIME(1, 2, 3.0000005)", hm(1, 2, 3, 1)},
                {"EPOCH_MS(TIMESTAMP '1969-12-31 23:59:59.9995')", 0L},
                {"EPOCH(TIMESTAMP '1969-12-31 23:59:59.9995')", -0.0005},
                {"TO_TIMESTAMP(-0.0000015)", utc(1969, 12, 31, 23, 59, 59, 999, 998)},
                {"TO_TIMESTAMP(CAST(1.5 AS DECIMAL(5,2)))", utc(1970, 1, 1, 0, 0, 1, 500)},
                {"DATE_DIFF('millisecond', TIME '10:59', TIME '11:01')", 120_000L},
                {"DATE_TRUNC('millisecond', TIME '10:20:30.123456')", hm(10, 20, 30, 123_000)},
                {"EXTRACT(week FROM DATE '2021-01-01')", 53L},
                {"TIMESTAMP '2024-01-01' + INTERVAL '-00:00:00.5'", utc(2023, 12, 31, 23, 59, 59, 500)},
                {"DATE '2024-01-01' = '2024-01-01T10:00:00'", true}, {"TIME '10:00' IN ('10:00')", true}};
        for (final var each : cases) {
            assertEquals(each[1], value((String) each[0]), (String) each[0]);
        }
    }

    @Test
    void testANullOperandIsTyped() {
        final Object[][] cases = {{"NULL + INTERVAL 1 DAY", DataType.INTERVAL},
                {"DATE '2024-01-01' - NULL", DataType.DATE}, {"NULL - DATE '2024-01-01'", DataType.DATE},
                {"DATE_TRUNC('day', NULL)", DataType.NULL},
                {"YEAR(NULL)", DataType.INT64}, {"LAST_DAY(NULL)", DataType.DATE},
                {"STRFTIME(NULL, 1)", DataType.STRING},
                {"STRPTIME(1, NULL)", DataType.TIMESTAMP}, {"DATE_DIFF('day', NULL, 1)", DataType.INT64},
                {"MAKE_DATE(NULL, NULL, NULL)", DataType.DATE}, {"EPOCH_MS(NULL)", DataType.INT64}};
        for (final var each : cases) {
            final var outcome = query("SELECT " + each[0] + " AS v");
            assertEquals(List.of(each[1]), types(outcome), (String) each[0]);
            assertNull(outcome.columns().getFirst().value(0), (String) each[0]);
        }
    }

    @Test
    void testAValuePast64BitsIsAnOverflow() {
        // A result past 64 bits is an overflow, never a wrapped date in range.
        for (final var expression : List.of("DATE '2024-01-01' - (-9223372036854775807 - 1)",
                "TO_TIMESTAMP(100000000000000)")) {
            assertEquals("date overflow: the result is outside the range of a DATE or TIMESTAMP",
                    failsWith(engine.execute("SELECT " + expression + " AS v"), Kind.INVALID).message(), expression);
        }
        // A year past the supported range names the call.
        for (final var expression : List.of("MAKE_DATE(9223372036854775807, 1, 1)", "MAKE_DATE(275760, 1, 1)",
                "MAKE_DATE(-271821, 1, 1)", "MAKE_TIMESTAMP(9223372036854775807, 1, 1, 0, 0, 0)")) {
            assertEquals("date overflow: " + expression + " is outside the range of a DATE",
                    failsWith(engine.execute("SELECT " + expression + " AS v"), Kind.INVALID).message(), expression);
        }
    }

    @Test
    void testSTRFTIMEWritesEveryCode() {
        assertEquals("2024|24|01|07| 7|007|15|03|04|05|123456|PM|Sun|Sunday|Jan|January|7|0|01|2024|+0000|UTC|%",
                value("STRFTIME(" + FORMATTED
                        + ", '%Y|%y|%m|%d|%e|%j|%H|%I|%M|%S|%f|%p|%a|%A|%b|%B|%u|%w|%V|%G|%z|%Z|%%')"));
        assertEquals("29/02/2024", value("STRFTIME(DATE '2024-02-29', '%d/%m/%Y')"));
    }

    // format and parse

    @Test
    void testSTRPTIMEReadsWhatSTRFTIMEWrites() {
        for (final var pattern : List.of("%Y-%m-%d %H:%M:%S.%f", "%d/%b/%Y %I:%M:%S.%f %p", "%A, %B %e %Y %H%M%S.%f",
                "%Y-%j %H:%M:%S.%f %Z", "%y%m%d %H:%M:%S.%f%z")) {
            assertEquals(utc(2024, 1, 7, 15, 4, 5, 123, 456),
                    value("STRPTIME(STRFTIME(" + FORMATTED + ", '" + pattern + "'), '" + pattern + "')"), pattern);
        }
        assertEquals(utc(2024, 1, 7, 15), value("STRPTIME('07/Jan/2024 03PM', '%d/%b/%Y %I%p')"));
    }

    @Test
    void testTextThatDoesNotMatch() {
        assertNull(value("TRY_STRPTIME('2024-13-01', '%Y-%m-%d')"));
        assertEquals(utc(2024, 1, 7), value("TRY_STRPTIME('2024-01-07', '%Y-%m-%d')"));
        failsWith(engine.execute("SELECT STRPTIME('2024-13-01', '%Y-%m-%d') AS v"), Kind.INVALID, "does not match");
        assertNull(value("STRPTIME(NULL, '%Y')"));
    }

    @Test
    void testAnUnknownCodeInALiteralFormatIsInvalidWhenPlanning() {
        ok(engine.register("none", times(List.of())));
        // A CAST with no conversion is INVALID, so CAST(id AS TIMESTAMP) is written
        // CAST(CAST(id AS VARCHAR) AS TIMESTAMP), a timestamp over no rows just the same.
        final var stamp = "CAST(CAST(id AS VARCHAR) AS TIMESTAMP)";
        final String[][] cases = {{"STRFTIME(" + stamp + ", '%Y-%Q')", "Unknown format code %Q"},
                {"STRPTIME(CAST(id AS VARCHAR), '%Q')", "Unknown format code %Q"},
                {"TRY_STRPTIME(CAST(id AS VARCHAR), '%Y%')", "Unknown format code"},
                {"STRFTIME(t, '%H')", "STRFTIME takes a DATE or TIMESTAMP first, not time"},
                {"STRPTIME(id, '%Y')", "STRPTIME takes a string first, not int64"},
                {"STRFTIME(" + stamp + ", 1)", "The format of STRFTIME must be a string"}};
        for (final var each : cases) {
            failsWith(engine.execute("SELECT " + each[0] + " AS v FROM none"), Kind.INVALID, each[1]);
        }
    }

    @Test
    void testAnUnknownCodeInAFormatFromAColumnIsInvalidPerCall() {
        ok(engine.register("patterns", ok(Table.of("patterns", List.of(ok(StringColumn.of("p", List.of("%Y", "%Q"),
                true))), new Schema(List.of(Field.of("p", DataType.STRING)))))));
        failsWith(engine.execute("SELECT STRFTIME(" + FORMATTED + ", p) AS v FROM patterns"), Kind.INVALID);
        assertEquals(List.of("2024"),
                column("SELECT STRFTIME(" + FORMATTED + ", p) AS v FROM patterns WHERE p = '%Y'"));
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    // TIME in text formats: the files are written and read directly, through the CSV and JSON readers and writers.

    @Test
    void testCSVRoundTripsWithASchema() throws IOException {
        final var storage = new LocalStorage();
        final var table = times(Arrays.asList(hm(9, 15), null, hm(23, 59, 59, 1)));
        ok(new CSVWriter(CSVOptions.defaults()).write(storage, at("t.csv"), table));
        assertTrue(Files.readString(directory.resolve("t.csv")).contains("09:15:00"));
        final var back = ok(new CSVReader(CSVOptions.builder().schema(table.schema()).build()).read(storage,
                at("t.csv"), ScanOptions.defaults()));
        assertEquals(table.column("t").value().orElseThrow().values(), back.column("t").value().orElseThrow().values());
    }

    @Test
    void testAMalformedCSVTimeIsReported() throws IOException {
        Files.writeString(directory.resolve("bad.csv"), "id,t\n0,25:00\n");
        failsWith(new CSVReader(CSVOptions.builder().schema(times(List.of()).schema()).build())
                .read(new LocalStorage(), at("bad.csv"), ScanOptions.defaults()), Kind.CORRUPT);
    }

    @Test
    void testJSONWritesTheTextForm() throws IOException {
        ok(new JSONWriter(JSONOptions.defaults()).write(new LocalStorage(), at("t.json"),
                times(List.of(hm(9, 15, 0, 5)))));
        assertTrue(Files.readString(directory.resolve("t.json")).replace(" ", "")
                .contains("\"t\":\"09:15:00.000005\""));
    }

    /**
     * A clock that moves on a second each time it is read.
     */
    private static final class Ticking extends Clock {

        private final AtomicInteger reads = new AtomicInteger();

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(final ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return utc(2024).plusSeconds(reads.getAndIncrement());
        }
    }
}
