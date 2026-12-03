package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests quoting in date and timestamp patterns: text in single quotes is literal, and two single quotes are one
 * apostrophe, as in {@code java.time.format.DateTimeFormatter}; and a pattern is tokenized the same way by the writer
 * and the reader.
 */
class PatternsTests {

    private static final Instant AT = Instant.parse("2024-03-05T07:08:09.012Z");
    private static final Instant DAY = Instant.parse("2024-01-02T00:00:00Z");
    private static final Schema DATES = new Schema(List.of(Field.of("d", DataType.DATE),
            Field.of("ts", DataType.TIMESTAMP)));
    private static final Location FILE = Location.parse("mem://test/t.csv").value();

    private static String written(final String pattern) {
        return CSVWriter.pattern(AT, pattern);
    }

    private static Instant read(final String value, final String pattern) {
        return Cells.temporal(value, pattern);
    }

    private static Table dates() {
        return ok(Table.rows("t", List.of(Map.of("d", DAY, "ts", Instant.parse("2024-01-02T03:04:05.678Z"))),
                DATES));
    }

    /**
     * The body line the writer writes for {@link #dates} under the patterns, and the row read back under them.
     */
    private static Map.Entry<String, Map<String, Object>> trip(final String date, final String timestamp) {
        final var storage = new MemoryStorage();
        ok(new CSVWriter(CSVOptions.builder().date(date).timestamp(timestamp).build()).write(storage, FILE,
                dates()));
        final var read = ok(new CSVReader(CSVOptions.builder().date(date).timestamp(timestamp).schema(DATES)
                .build()).read(storage, FILE, ScanOptions.defaults()));
        return Map.entry(body(storage), read.row(0));
    }

    // A pattern is tokenized the same way by the writer and the reader.

    private static String body(final MemoryStorage storage) {
        try (var input = ok(storage.open(FILE))) {
            return new String(ok(input.read(0, (int) input.length())), StandardCharsets.UTF_8).split("\n")[1];
        }
    }

    @Test
    void testQuotedTextIsWrittenLiterallyTokenLettersIncluded() {
        assertEquals("Mon 03", written("'Mon' MM"));
        assertEquals("2024-03-05T07:08", written("yyyy-MM-dd'T'HH:mm"));
        assertEquals("at 7 o'clock", written("'at' H 'o''clock'"));
        assertEquals("2024'03", written("yyyy''MM"));
    }

    @Test
    void testQuotedTextIsReadLiterallyTokenLettersIncluded() {
        assertEquals(Instant.parse("2024-03-05T00:00:00Z"), read("Day 05/03/2024", "'Day' dd/MM/yyyy"));
        assertEquals(Instant.parse("2024-03-05T07:08:00Z"), read("2024-03-05T07:08", "yyyy-MM-dd'T'HH:mm"));
        assertEquals(Instant.parse("2024-03-05T07:00:00Z"), read("2024-03-05 7 o'clock", "yyyy-MM-dd H 'o''clock'"));
        assertNull(read("Dax 05/03/2024", "'Day' dd/MM/yyyy"));
    }

    @Test
    void testAPatternWithoutQuotesIsUnchanged() {
        assertEquals("2024-03-05 07:08:09.012", written("yyyy-MM-dd HH:mm:ss.SSS"));
        assertEquals(Instant.parse("2023-12-31T00:00:00Z"), read("31/12/2023", "dd/MM/yyyy"));
    }

    @Test
    void testAnUnterminatedQuoteIsRejectedByTheOptions() {
        failsWith(CSVOptions.builder().date("'Day dd").build().check(), Kind.INVALID,
                "CSVOptions.date has an unterminated quote: 'Day dd");
        failsWith(CSVOptions.builder().timestamp("yyyy 'x").build().check(), Kind.INVALID,
                "CSVOptions.timestamp has an unterminated quote: yyyy 'x");
        assertTrue(CSVOptions.builder().date("'Day' dd").timestamp("HH''mm").build().check().ok());
    }

    @Test
    void testAQuotedPatternRoundTripsThroughTheWriterAndReader() {
        final var options = CSVOptions.builder().date("'Mon' MM, yyyy-dd").build();
        final var field = Field.of("d", DataType.DATE);
        final var table = Table.of("t", List.of(Columns.of(field, List.of(Instant.parse("2024-03-05T00:00:00Z")))
                .value()), new Schema(List.of(field))).value();
        final var text = new CSVWriter(options).text(table).value();
        assertEquals("d\n\"Mon 03, 2024-05\"", text);
        final var back = new CSVReader(options).read(text, ScanOptions.defaults()).value();
        assertEquals(DataType.DATE, back.schema().field("d").orElseThrow().type());
        assertEquals(Instant.parse("2024-03-05T00:00:00Z"), back.row(0).get("d"));
    }

    @Test
    void testAMonthRunIsOneFieldAsWideAsTheRun() {
        final var trip = trip("dd/MMM/yyyy", "yyyy-M-d");
        // Not the chained replacement's 02/011/2024.
        assertEquals("02/001/2024,2024-1-2", trip.getKey());
        assertEquals(DAY, trip.getValue().get("d"));
        assertEquals(DAY, trip.getValue().get("ts"));
    }

    @Test
    void testQuotedTextIsLiteralBothWays() {
        final var trip = trip("'day' dd 'of' MM yyyy", "yyyy-MM-dd'T'HH:mm:ss");
        assertEquals("day 02 of 01 2024,2024-01-02T03:04:05", trip.getKey());
        assertEquals(DAY, trip.getValue().get("d"));
        assertEquals(Instant.parse("2024-01-02T03:04:05Z"), trip.getValue().get("ts"));
    }

    @Test
    void testTwoQuotesAreOneInsideQuotesOrOut() {
        final var trip = trip("dd''MM''yyyy", "'it''s' yyyy");
        assertEquals("02'01'2024,it's 2024", trip.getKey());
        assertEquals(DAY, trip.getValue().get("d"));
        assertEquals(Instant.parse("2024-01-01T00:00:00Z"), trip.getValue().get("ts"));
    }

    @Test
    void testTheWriterWritesMillisecondsAsWideAsTheirRun() {
        final var storage = new MemoryStorage();
        ok(new CSVWriter(CSVOptions.builder().timestamp("HH:mm:ss.SSS").build()).write(storage, FILE, dates()));
        assertEquals("03:04:05.678", body(storage).split(",")[1]);
    }

    /**
     * The error names the option, {@code CSVOptions.date}.
     */
    @Test
    void testAnUnterminatedQuoteIsInvalidNamingTheOption() {
        final var options = CSVOptions.builder().date("yyyy'x").build();
        final var storage = new MemoryStorage();
        failsWith(new CSVWriter(options).write(storage, FILE, dates()), Kind.INVALID,
                "CSVOptions.date has an unterminated quote");
        ok(storage.publish(FILE, "d\n2024\n".getBytes(StandardCharsets.UTF_8)));
        failsWith(new CSVReader(options).read(storage, FILE, ScanOptions.defaults()), Kind.INVALID,
                "CSVOptions.date");
    }
}
