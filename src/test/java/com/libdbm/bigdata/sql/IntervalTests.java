package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowReader;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * INTERVAL as a value, each answer as DuckDB gives it: literals, arithmetic and its typing, AGE, range checks,
 * spilling, casts, and an interval column through Arrow and Parquet.
 */
class IntervalTests {

    /**
     * A UTC instant as {@code yyyy-MM-dd HH:mm:ss.SSSZ}.
     */
    private static final DateTimeFormatter REFERENCE = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSS'Z'")
            .withZone(ZoneOffset.UTC);

    private static final LocalStorage LOCAL = new LocalStorage();

    private SQLEngine engine;

    @TempDir
    private Path directory;

    private static String text(final Object value) {
        return value instanceof Instant at ? REFERENCE.format(at) : String.valueOf(value);
    }

    private static Table frame() {
        final var rows = new ArrayList<Map<String, Object>>();
        rows.add(Map.of("x", new Interval(1, -2, 3)));
        rows.add(Collections.singletonMap("x", null));
        return ok(Table.rows("t", rows));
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
     * The rows of {@code sql}, each value as its text, an instant as {@link #REFERENCE} writes it.
     */
    private List<List<String>> rows(final String sql) {
        final var table = ok(engine.execute(sql));
        final var out = new ArrayList<List<String>>();
        for (var row = 0; row < table.size(); row++) {
            final var cells = new ArrayList<String>();
            for (final var column : table.columns()) {
                cells.add(text(column.value(row)));
            }
            out.add(cells);
        }
        return out;
    }

    @Test
    void testIntervalsAreWrittenAsDuckDBWritesThem() {
        assertEquals(List.of(List.of("3 days", "1 day 02:30:00", "1 day 12:00:00", "1 year 2 months", "-01:30:00",
                "00:00:00", "25:00:00", "1 year 2 months 3 days 04:05:06.789", "00:00:00.000001")),
                rows("SELECT INTERVAL 3 DAY, INTERVAL '1 day 02:30:00', INTERVAL '1.5 days', "
                        + "INTERVAL '14 months', INTERVAL '-90 minutes', INTERVAL '0 days', "
                        + "INTERVAL '25 hours', INTERVAL '1 year 2 months 3 days 04:05:06.789', "
                        + "INTERVAL '0.000001 seconds'"));
        final var result = ok(engine.execute("SELECT INTERVAL '1 day' x"));
        assertEquals(DataType.INTERVAL, result.schema().fields().getFirst().type());
        assertEquals(new Interval(0, 1, 0), ((ListColumn) result.column(0)).toInterval(0));
    }

    @Test
    void testTimestampMinusTimestampAndAGE() {
        assertEquals(List.of(List.of("31 days 01:30:00", "-60 days -00:00:01", "31")),
                rows("SELECT TIMESTAMP '2024-03-01 10:00:00' - TIMESTAMP '2024-01-30 08:30:00', "
                        + "TIMESTAMP '2024-01-01' - TIMESTAMP '2024-03-01 00:00:01', "
                        + "DATE '2024-03-01' - DATE '2024-01-30'"));
        assertEquals(List.of(List.of("1 year 1 month 2 days 01:30:00", "1 year 1 month 2 days", "-1 month -1 day",
                "1 month 2 days", "1 month 12:00:00")),
                rows("SELECT AGE(TIMESTAMP '2024-03-01 10:00:00', TIMESTAMP '2023-01-30 08:30:00'), "
                        + "AGE(DATE '2024-03-01', DATE '2023-01-30'), "
                        + "AGE(TIMESTAMP '2024-01-31', TIMESTAMP '2024-03-01'), "
                        + "AGE(TIMESTAMP '2024-03-31', TIMESTAMP '2024-02-29'), "
                        + "AGE(TIMESTAMP '2024-03-01 00:00:00', TIMESTAMP '2024-01-31 12:00:00')"));
    }

    @Test
    void testAGEOfOneTimestampCountsFromMidnightToday() {
        final var clock = Clock.fixed(Instant.parse("2026-11-15T13:45:00Z"), ZoneOffset.UTC);
        try (var clocked = ok(SQLEngine.open(EngineOptions.builder().clock(clock).build()))) {
            final var result = ok(clocked.execute("SELECT AGE(TIMESTAMP '2024-01-01') a"));
            assertEquals("2 years 10 months 14 days", result.column("a").value().orElseThrow().value(0).toString());
        }
    }

    @Test
    void testArithmeticOnIntervals() {
        assertEquals(List.of(List.of("1 day 02:00:00", "1 day -25:00:00", "3 days", "06:00:00", "-1 day",
                "2024-01-30 00:00:00.000Z")),
                rows("SELECT INTERVAL '1 day' + INTERVAL '2 hours', "
                        + "INTERVAL '1 day' - INTERVAL '25 hours', INTERVAL '1 day' * 3, "
                        + "2 * INTERVAL '3 hours', -INTERVAL '1 day', "
                        + "TIMESTAMP '2024-01-01' + (TIMESTAMP '2024-03-01' - TIMESTAMP '2024-02-01')"));
    }

    @Test
    void testAFractionCarriesDownToTheFieldBelowRoundedHalfToEven() {
        assertEquals(List.of(List.of("1 month 15 days", "1 day", "08:00:00", "15 days", "15 days 12:00:00",
                "1 day 04:48:00", "00:00:00", "00:00:00.000002", "-1 month -15 days", "null")),
                rows("SELECT INTERVAL '1 month' * 1.5, INTERVAL '2 days' * 0.5, "
                        + "INTERVAL '1 day' / 3, INTERVAL '1 month' / 2, "
                        + "INTERVAL '1 month 1 day' * 0.5, INTERVAL '3 days' / 2.5, "
                        + "INTERVAL '1 microsecond' * 0.5, INTERVAL '3 microseconds' / 2, "
                        + "INTERVAL '-1 month' * 1.5, INTERVAL '1 hour' / 0"));
    }

    @Test
    void testEXTRACTAndDATEPARTReadItsFieldsAsDuckDBDoes() {
        assertEquals(List.of(List.of(1L, 2L, 2L, 1L, 30L, 26L, 30L, 1500L, 3L, 95400.0, 31557600.0)),
                JoinTests.values(engine, "SELECT EXTRACT(day FROM INTERVAL '1 day 02:30:00'), "
                        + "EXTRACT(hour FROM INTERVAL '1 day 02:30:00'), "
                        + "EXTRACT(month FROM INTERVAL '14 months'), "
                        + "EXTRACT(year FROM INTERVAL '14 months'), "
                        + "EXTRACT(minute FROM INTERVAL '90 minutes'), "
                        + "DATE_PART('hour', INTERVAL '26 hours'), "
                        + "EXTRACT(second FROM INTERVAL '1 minute 30.5 seconds'), "
                        + "EXTRACT(millisecond FROM INTERVAL '1.5 seconds'), "
                        + "EXTRACT(quarter FROM INTERVAL '7 months'), "
                        + "EXTRACT(epoch FROM INTERVAL '1 day 02:30:00'), "
                        + "EXTRACT(epoch FROM INTERVAL '1 year')"));
        failsWith(engine.execute("SELECT EXTRACT(dow FROM INTERVAL '1 day')"), Kind.INVALID,
                "DATE_PART: a interval has no dayofweek");
    }

    /**
     * The clock part of interval text takes any hour, as DuckDB's interval reader does: up to nine digits, the
     * minutes and seconds droppable at the end, a fraction cut past six digits. A TIME keeps hours 0 to 23.
     */
    @Test
    void testIntervalTextTakesAnyHour() {
        assertEquals(List.of(List.of("25:00:00", "25:00:00", "01:00:00", "-100:30:00", "1 day 48:00:05",
                "00:00:01.123456", "25:00:00")),
                rows("SELECT INTERVAL '25:00:00', INTERVAL '25:00', INTERVAL '01:', INTERVAL '-100:30', "
                        + "INTERVAL '1 day 48:00:05', INTERVAL '0:0:1.1234567', CAST('25:00:00' AS INTERVAL)"));
        failsWith(engine.execute("SELECT INTERVAL '1:60'"), Kind.INVALID, "1:60");
        failsWith(engine.execute("SELECT INTERVAL '1234567890:00'"), Kind.INVALID, "1234567890:00");
        failsWith(engine.execute("SELECT TIME '25:00:00'"), Kind.INVALID, "25:00:00");
    }

    @Test
    void testCASTToAndFromTextTYPEOFAndNoOtherConversion() {
        assertEquals(List.of(List.of("02:00:00", "1 day 02:00:00", "null", "INTERVAL")),
                rows("SELECT CAST('2 hours' AS INTERVAL), CAST(INTERVAL '1 day 2 hours' AS VARCHAR), "
                        + "TRY_CAST('abc' AS INTERVAL), TYPEOF(INTERVAL 1 DAY)"));
        failsWith(engine.execute("SELECT CAST('abc' AS INTERVAL)"), Kind.INVALID, "abc");
        failsWith(engine.execute("SELECT CAST(INTERVAL 1 DAY AS BIGINT)"), Kind.INVALID, "interval");
        failsWith(engine.execute("SELECT INTERVAL '1 day' + 1"), Kind.INVALID, "interval");
    }

    /**
     * The typing of interval arithmetic, and its messages.
     */
    @Test
    void testTheTypesOfIntervalArithmetic() {
        final var result = ok(engine.execute("SELECT NULL + INTERVAL 1 DAY a, DATE '2024-01-31' + "
                + "(INTERVAL '1 month' * 1) b, TIME '23:00' + INTERVAL '2 hours' * 1 c, INTERVAL '2 hours' * 1 "
                + "+ TIME '23:00' d, (INTERVAL '1 day' * 1) + DATE '2024-01-01' e, INTERVAL '1 day' * 1.5e0 f"));
        assertEquals(List.of(DataType.INTERVAL, DataType.TIMESTAMP, DataType.TIME, DataType.TIME, DataType.TIMESTAMP,
                DataType.INTERVAL), result.schema().fields().stream().map(field -> field.type()).toList());
        assertEquals(List.of(List.of("null", "2024-02-29 00:00:00.000Z", "PT1H", "PT1H",
                "2024-01-02 00:00:00.000Z", "1 day 12:00:00")), rows(
                        "SELECT NULL + INTERVAL 1 DAY a, "
                                + "DATE '2024-01-31' + (INTERVAL '1 month' * 1) b, TIME '23:00' + INTERVAL '2 hours' * 1 c, "
                                + "INTERVAL '2 hours' * 1 + TIME '23:00' d, (INTERVAL '1 day' * 1) + DATE '2024-01-01' e, "
                                + "INTERVAL '1 day' * 1.5e0 f"));
        for (final var each : List.of(List.of("INTERVAL '1 day' / INTERVAL '1 day'", "Cannot apply / to interval and "
                + "interval"), List.of("INTERVAL '1 day' % 2", "Cannot apply % to interval and int32"),
                List.of("1 - INTERVAL '1 day'", "Cannot apply - to int32 and interval"),
                List.of("2 / INTERVAL '1 day'", "Cannot apply / to int32 and interval"),
                List.of("'a' + INTERVAL '1 day' * 1", "Cannot apply + to string and interval"))) {
            failsWith(engine.execute("SELECT " + each.getFirst()), Kind.INVALID, each.getLast());
        }
    }

    /**
     * A borrowed day counts the earlier month's days, and a column shifts back.
     */
    @Test
    void testAGEBorrowsFromTheEarlierMonth() {
        assertEquals(List.of(List.of("-1 month -1 day", "1 month 1 day", "null", "2024-02-29 00:00:00.000Z")),
                rows("SELECT AGE(TIMESTAMP '2024-02-29', TIMESTAMP '2024-04-01'), AGE(TIMESTAMP '2024-04-01', "
                        + "TIMESTAMP '2024-02-29'), AGE(NULL, DATE '2024-01-01'), "
                        + "DATE '2024-03-31' - INTERVAL '1 month' * 1"));
        failsWith(engine.execute("SELECT AGE(DATE '2024-01-01', 1)"), Kind.INVALID,
                "AGE takes a DATE or TIMESTAMP, not int32");
        failsWith(engine.execute("SELECT AGE(DATE '2024-01-01', DATE '2024-01-01', DATE '2024-01-01')"),
                Kind.INVALID, "AGE takes 2 arguments, not 3");
    }

    /**
     * A result past the range of an interval is refused, as DuckDB refuses it.
     */
    @Test
    void testArithmeticPastTheRangeIsAnOverflow() {
        for (final var sql : List.of("SELECT INTERVAL '1 day' * 3000000000",
                "SELECT INTERVAL '1 day' * 1e20", "SELECT INTERVAL '2147483647 days' + INTERVAL '1 day'",
                "SELECT INTERVAL '9223372036854775807 microseconds' + INTERVAL '1 microsecond'",
                "SELECT TIMESTAMP '275000-01-01' - TIMESTAMP '-271000-01-01'")) {
            failsWith(engine.execute(sql), Kind.INVALID,
                    "interval overflow: the result is outside the range of an INTERVAL");
        }
        failsWith(engine.execute("SELECT TIMESTAMP '2024-01-01' + INTERVAL '1 day' * 1000000000"), Kind.INVALID,
                "date overflow");
    }

    @Test
    void testIntervalsCompareGroupAndSortByTheirNormalizedValue() {
        assertEquals(List.of(List.of("true", "true", "true", "true")),
                rows("SELECT INTERVAL '1 month' = INTERVAL '30 days', INTERVAL '1 day' < INTERVAL '25 hours', "
                        + "INTERVAL '1 day' IN (INTERVAL '24 hours'), '1 day'::INTERVAL > '23 hours'::INTERVAL"));
        assertEquals(List.of(List.of("1 day", "1"), List.of("1 month", "2")),
                rows("SELECT x, COUNT(*) FROM (VALUES (INTERVAL '1 month'), (INTERVAL '30 days'), "
                        + "(INTERVAL '1 day')) v(x) GROUP BY x ORDER BY x"));
        assertEquals(List.of(List.of("-1 day"), List.of("29 days"), List.of("31 days"), List.of("1 month 1 day")),
                rows("SELECT x FROM (VALUES (INTERVAL '31 days'), (INTERVAL '29 days'), "
                        + "(INTERVAL '-1 day'), (INTERVAL '1 month 1 day')) v(x) ORDER BY x"));
        assertEquals(List.of(List.of("1 day", "36:00:00")),
                rows("SELECT MIN(x), MAX(x) FROM (VALUES (INTERVAL '1 day'), (INTERVAL '36 hours')) v(x)"));
        assertEquals(List.of(List.of("1 day")),
                rows("SELECT x FROM (VALUES (INTERVAL '1 day')) v(x) WHERE x = '24 hours'"));
    }

    @Test
    @Timeout(60)
    void testAnIntervalColumnSortsPastTheBudgetThroughAnArrowRun() {
        try (var spilled = ok(SQLEngine.open(EngineOptions.builder().memory(64L << 10).strict(true)
                .directory(directory).build()))) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 20_000; i++) {
                rows.add(Map.of("k", (long) i, "x", new Interval(0, i % 97, i * 1001L)));
            }
            ok(spilled.register("s", ok(Table.rows("s", rows))));
            // No LIMIT: a top-N would hold two rows and never spill.
            final var sorted = ok(spilled.execute("SELECT x FROM s ORDER BY x DESC, k"));
            assertEquals(20_000, sorted.size());
            assertEquals(List.of("96 days 00:00:20.000981", "96 days 00:00:19.903884"),
                    List.of(sorted.column(0).value(0).toString(), sorted.column(0).value(1).toString()));
        }
    }

    /**
     * A sort, a join, an aggregate and a DISTINCT over intervals past the spill threshold read back
     * what they hold in memory, spans of one normalized value meeting as one.
     */
    @Test
    @Timeout(60)
    void testASortAJoinAndAnAggregatePastTheThresholdReadBackTheSameValues() throws IOException {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 3_000; i++) {
            // Every third span is a month written as days, which joins and groups with one written as a month.
            rows.add(Map.of("k", (long) i, "x", i % 3 == 0 ? new Interval(0, 30 * (i % 7), 0)
                    : new Interval(i % 7, 0, i % 5 * 1_000_000L)));
        }
        final var table = ok(Table.rows("s", rows));
        final var queries = List.of("SELECT x, k FROM s ORDER BY x, k",
                "SELECT a.k, b.k, a.x FROM s a JOIN s b ON a.x = b.x WHERE a.k < 40 ORDER BY a.k, b.k",
                "SELECT x, COUNT(*), MIN(k), MAX(x) FROM s GROUP BY x ORDER BY x",
                "SELECT DISTINCT x FROM s ORDER BY x");
        final var memory = new ArrayList<List<String>>();
        try (var plain = SortSpillTests.engine(0, directory)) {
            ok(plain.register("s", table));
            for (final var sql : queries) {
                memory.add(ok(plain.execute(sql)).rows().stream().map(Object::toString).toList());
            }
        }
        // An engine a query: its session's marker is refreshed at most once a second, so
        // a deleted marker shows a spill only at a session's first refresh.
        for (var i = 0; i < queries.size(); i++) {
            try (var spilling = SortSpillTests.engine(1, directory)) {
                ok(spilling.register("s", table));
                Files.deleteIfExists(SortSpillTests.marker(directory));
                assertEquals(memory.get(i), ok(spilling.execute(queries.get(i))).rows().stream()
                        .map(Object::toString).toList(), queries.get(i));
                assertTrue(Files.exists(SortSpillTests.marker(directory)), "spilled: " + queries.get(i));
            }
        }
        // 35 values: the months as days meet the months, and 200 rows hold none.
        assertEquals(35, memory.get(2).size());
        assertEquals(35, memory.get(3).size());
        assertEquals("{x=00:00:00, COUNT=200, MIN=0, MAX=00:00:00}", memory.get(2).getFirst());
    }

    /**
     * CAST, TRY_CAST and TYPEOF of an interval: the type name, text, and no other conversion.
     */
    @Test
    void testTheTypeNameTextAndNoOtherConversion() {
        assertEquals(List.of(List.of("1 day", "null", "1 day 12:00:00", "null", "null", "INTERVAL")),
                rows("SELECT '1 day'::INTERVAL, CAST(NULL AS INTERVAL), CAST(' 1.5 days ' AS INTERVAL), "
                        + "TRY_CAST(INTERVAL '1 day' AS BIGINT), TRY_CAST(5 AS INTERVAL), TYPEOF(CAST('1 day' AS "
                        + "INTERVAL))"));
        failsWith(engine.execute("SELECT CAST(5 AS INTERVAL)"), Kind.INVALID,
                "Cannot CAST an int32 to interval: there is no conversion");
        failsWith(engine.execute("SELECT CAST(INTERVAL '1 day' AS BLOB)"), Kind.INVALID,
                "Cannot CAST an interval to binary: there is no conversion");
        failsWith(engine.execute("SELECT CAST('' AS INTERVAL)"), Kind.INVALID,
                "Could not convert '' to interval: CAST takes only text in the strict form of the type");
        failsWith(engine.execute("SELECT INTERVAL '1 day' = 1"), Kind.INVALID,
                "Cannot compare an interval with an int32; CAST one side to the other's type");
    }

    // Files: an interval column through Arrow and Parquet.

    /**
     * A field past the 32 bits an interval holds is refused, as DuckDB refuses it.
     */
    @Test
    void testAFieldPastItsRangeIsRefused() {
        failsWith(engine.execute("SELECT INTERVAL '3000000000 days'"), Kind.INVALID,
                "Invalid INTERVAL literal '3000000000 days'");
        failsWith(engine.execute("SELECT CAST('2147483647 days 1 day' AS INTERVAL)"), Kind.INVALID,
                "Could not convert");
        assertEquals(List.of(List.of("2147483647 days", "-178956970 years -8 months")),
                rows("SELECT INTERVAL '2147483647 days', INTERVAL '-2147483648 months'"));
    }

    @Test
    void testFilesArrowHoldsAnIntervalExactly() {
        final var path = Location.file(directory.resolve("t.arrow").toString());
        ok(new ArrowWriter(ArrowOptions.defaults()).write(LOCAL, path, frame()));
        final var read = ok(new ArrowReader(ArrowOptions.defaults()).read(LOCAL, path, ScanOptions.defaults()));
        final var column = read.column("x").value().orElseThrow();
        assertEquals(DataType.INTERVAL, column.type());
        assertEquals(Arrays.asList(new Interval(1, -2, 3), null), column.values());
        assertEquals("1 month -2 days 00:00:00.000003", column.value(0).toString());
    }

    /**
     * Parquet holds an interval column: the writer writes the column through its metadata form and the reader reads
     * it back.
     */
    @Test
    void testFilesParquetHoldsAnIntervalColumnThroughItsMetadata() {
        final var path = Location.file(directory.resolve("t.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, path, frame()));
        final var column = ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, path, ScanOptions.defaults()))
                .column("x").value().orElseThrow();
        assertEquals(DataType.INTERVAL, column.type());
        assertEquals(Arrays.asList(new Interval(1, -2, 3), null), column.values());
    }
}
