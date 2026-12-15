package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.internal.Files;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.schema;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Delta skips files by date, timestamp and decimal bounds, and a timestamp maximum truncated to milliseconds still
 * keeps its last microseconds. Files read are counted by the Parquet footers parsed. Iceberg's pruning is tested in
 * its own package.
 */
@Timeout(60)
class LakePruningTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final Schema SCHEMA = schema(Field.of("id", DataType.INT64), Field.of("d", DataType.DATE),
            Field.of("ts", DataType.TIMESTAMP), Field.decimal("m", 10, 2));

    @TempDir
    Path directory;

    /**
     * A one-row table for day {@code day} of 2024, a timestamp at noon and {@code day} units.
     */
    private static Table day(final int day) {
        final var date = Instant.parse("2024-01-01T00:00:00Z").plus(day - 1, ChronoUnit.DAYS);
        return table(SCHEMA, List.of(row("id", (long) day, "d", date, "ts", date.plus(12, ChronoUnit.HOURS), "m",
                BigDecimal.valueOf(day * 100L, 2))));
    }

    @Test
    void testADeltaTimestampMaximumTruncatedToMillisecondsStillKeepsItsLastMicroseconds() {
        // Spark writes timestamp statistics truncated to milliseconds: a file whose largest value is
        // 12:00:00.000500 records a maximum of .000.
        final var add = new Add("f.parquet", Map.of(), 1, 0, true, "{\"numRecords\":1,\"minValues\":{\"ts\":"
                + "\"2024-01-01T12:00:00.000Z\"},\"maxValues\":{\"ts\":\"2024-01-01T12:00:00.000Z\"},"
                + "\"nullCount\":{\"ts\":0}}", null);
        final var at = schema(Field.of("ts", DataType.TIMESTAMP));
        final var noon = Instant.parse("2024-01-01T12:00:00Z");
        assertTrue(Files.mayMatch(add, RowFilter.compare("ts", FilterOp.GT, noon.plus(400, ChronoUnit.MICROS)), at));
        assertFalse(Files.mayMatch(add, RowFilter.compare("ts", FilterOp.GT, noon.plus(999, ChronoUnit.MICROS)),
                at));
    }

    @Test
    void testADecimalBoundPastADoublesDigitsIsComparedExactly() {
        // A double would round the maximum 12345678901234567.89 up to ...568, so m > ...567.95 would keep the file;
        // read exactly, the bound proves no row matches. Its minimum keeps the file for m < ...567.95.
        final var add = new Add("f.parquet", Map.of(), 1, 0, true, "{\"numRecords\":1,\"minValues\":{\"m\":"
                + "12345678901234567.89},\"maxValues\":{\"m\":12345678901234567.89},\"nullCount\":{\"m\":0}}", null);
        final var at = schema(Field.decimal("m", 20, 2));
        final var cut = new Decimal(new BigInteger("1234567890123456795"), 2);
        assertFalse(Files.mayMatch(add, RowFilter.compare("m", FilterOp.GT, cut), at));
        assertTrue(Files.mayMatch(add, RowFilter.compare("m", FilterOp.LT, cut), at));
        // A double rounds 12345678901234566.90 down to ...566, so a reader comparing doubles skips this file for
        // m > ...566.50, which its row matches; read exactly, it is kept.
        final var lower = new Add("f.parquet", Map.of(), 1, 0, true, "{\"numRecords\":1,\"minValues\":{\"m\":"
                + "12345678901234566.90},\"maxValues\":{\"m\":12345678901234566.90},\"nullCount\":{\"m\":0}}", null);
        assertTrue(Files.mayMatch(lower, RowFilter.compare("m", FilterOp.GT, new Decimal(
                new BigInteger("1234567890123456650"), 2)), at));
    }

    /**
     * A decimal bound another writer rounded through a double is widened, so the file holding the matching row is
     * kept. delta-rs 1.6.0 writes 12345678901234567 as {@code 12345678901234568}, 12345678901234566.90 as
     * {@code 1.2345678901234568e+16} and 12345678901234.0231 as {@code 12345678901234.021}; read exactly, each is on
     * the far side of its row.
     */
    @Test
    void testADecimalBoundRoundedThroughADoubleIsWidened() {
        final var cents = schema(Field.decimal("m", 20, 2));
        final var below = RowFilter.compare("m", FilterOp.LT, new Decimal(new BigInteger("1234567890123456700"), 2));
        for (final var bound : List.of("12345678901234568", "1.2345678901234568e+16")) {
            assertTrue(Files.mayMatch(bounded(bound), below, cents), bound);
        }
        final var fine = schema(Field.decimal("m", 20, 4));
        assertTrue(Files.mayMatch(bounded("12345678901234.021"), RowFilter.compare("m", FilterOp.GT, new Decimal(
                new BigInteger("123456789012340225"), 4)), fine));
        // A bound no double gives, or a short one, is exact.
        assertFalse(Files.mayMatch(bounded("12.30"), RowFilter.compare("m", FilterOp.GT, new Decimal(
                BigInteger.valueOf(1231), 2)), cents));
        assertFalse(Files.mayMatch(bounded("\"12345678901234568\""), below, cents));
    }

    /**
     * An add of one row whose {@code m} has {@code bound} as its minimum and maximum, written as JSON.
     */
    private static Add bounded(final String bound) {
        return new Add("f.parquet", Map.of(), 1, 0, true, "{\"numRecords\":1,\"minValues\":{\"m\":" + bound
                + "},\"maxValues\":{\"m\":" + bound + "},\"nullCount\":{\"m\":0}}", null);
    }

    @Test
    void testADecimalOrInstantFilterMatchesRowsExactly() {
        // A reader without statistics filters each row: a decimal compares exactly with any number, an instant with
        // an instant, and text is read in the filter's type.
        final var half = RowFilter.compare("m", FilterOp.GT, new Decimal(BigInteger.valueOf(250), 2));
        assertTrue(half.matches(Map.of("m", new BigDecimal("2.51"))));
        assertFalse(half.matches(Map.of("m", 2.5)));
        assertTrue(half.matches(Map.of("m", "3.00")));
        assertFalse(half.matches(Map.of("m", Double.NaN)));
        final var day = RowFilter.compare("d", FilterOp.GE, Instant.parse("2024-01-02T00:00:00Z"));
        assertTrue(day.matches(Map.of("d", Instant.parse("2024-01-02T00:00:00Z"))));
        assertFalse(day.matches(Map.of("d", Instant.parse("2024-01-01T23:59:59Z"))));
        assertTrue(day.matches(Map.of("d", " 2024-01-03 ")));
        assertFalse(day.matches(Map.of("d", 5L)));
    }

    @Test
    void testDecimalAndDatePartitionValuesAreJudged() {
        // A partition value is the exact bound of its file: a decimal at its column's scale, a date as its day.
        final var add = new Add("f.parquet", Map.of("m", "12.50", "d", "2024-01-02"), 1, 0, true, null, null);
        final var at = schema(Field.decimal("m", 10, 2), Field.of("d", DataType.DATE));
        assertFalse(Files.mayMatch(add, RowFilter.compare("m", FilterOp.EQ, 100L), at));
        assertTrue(Files.mayMatch(add, RowFilter.compare("m", FilterOp.EQ, new Decimal(BigInteger.valueOf(125), 1)),
                at));
        assertFalse(Files.mayMatch(add, RowFilter.compare("d", FilterOp.GT, Instant.parse("2024-01-02T00:00:00Z")),
                at));
        assertTrue(Files.mayMatch(add, RowFilter.compare("d", FilterOp.GE, Instant.parse("2024-01-02T00:00:00Z")),
                at));
    }

    @Nested
    class DeltaFilesSkippedByBounds {

        private Path path;

        @BeforeEach
        void setup() {
            path = directory.resolve("delta");
            for (final var day : List.of(1, 2, 3)) {
                ok(new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.APPEND).build()).write(LOCAL,
                        location(path), day(day)));
            }
        }

        @ParameterizedTest(name = "{0}")
        @CsvSource(delimiter = '|', value = {
                "d >= DATE '2024-01-03'|3",
                "ts < TIMESTAMP '2024-01-02 00:00:00'|1",
                "m = 2.00|2",
                "m > 2.50|3"})
        void testFilesSkippedByBounds(final String where, final long id) {
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
                final var footers = Counters.current().footers.get();
                final var table = ok(engine.execute("SELECT id FROM '" + path + "' WHERE " + where));
                assertEquals(List.of(id), table.column("id").value().orElseThrow().values());
                assertEquals(1, Counters.current().footers.get() - footers, "one of three files read");
            }
        }
    }
}
