package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.csv.internal.Sniffer;
import com.libdbm.bigdata.format.csv.internal.Sniffer.Sniffed;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault.Operation;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The CSV dialect sniffer, ported from Dart's {@code csv_sniffer_test.dart}. Each expectation is DuckDB 1.5.5's
 * {@code sniff_csv} on the same text, where its empty escape is the quote itself here (RFC 4180 doubling), or empty
 * with no quote.
 */
class SnifferTests {

    private static final String NONE = "";

    private static Sniffed sniff(final String text, final Dialect hints, final CSVOptions options) {
        return new Sniffer(options, hints, Sniffer.NONE).sniff(text, true).value();
    }

    private static Sniffed sniff(final String text) {
        return sniff(text, Dialect.none(), CSVOptions.defaults());
    }

    private static Sniffed sniff(final String text, final CSVOptions options) {
        return sniff(text, Dialect.none(), options);
    }

    private static Sniffed sniff(final String text, final Dialect hints) {
        return sniff(text, hints, CSVOptions.defaults());
    }

    private static List<List<Object>> values(final String text, final CSVOptions options) {
        final var table = new CSVReader(options).read(text, ScanOptions.defaults()).value();
        final var rows = new ArrayList<List<Object>>();
        for (final var row : table.rows()) {
            rows.add(new ArrayList<>(row.values()));
        }
        return rows;
    }

    static Stream<Arguments> delimiters() {
        return Stream.of(Arguments.of("comma", "a,b\n1,x\n2,y\n", ","),
                Arguments.of("semicolon", "a;b;c\n1;x;2.5\n2;y;3.5\n", ";"),
                Arguments.of("pipe", "a|b\n1|x\n2|y\n", "|"),
                Arguments.of("tab", "a\tb\n1\tx\n2\ty\n", "\t"),
                // A comma inside a field does not make the comma the delimiter.
                Arguments.of("semicolon with decimal commas", "a;b\n1,5;x\n", ";"),
                // The line ending does not change the dialect; the reader ends a line at any of the three.
                Arguments.of("CRLF", "a,b\r\n1,x\r\n2,y\r\n", ","),
                Arguments.of("CR", "a,b\r1,x\r2,y\r", ","));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("delimiters")
    void testTheDelimiter(final String name, final String text, final String delimiter) {
        assertEquals(new Sniffed(delimiter, NONE, NONE), sniff(text));
    }

    @Nested
    class TheQuoteAndEscape {

        @Test
        void testDoubleQuoted() {
            assertEquals(new Sniffed(",", "\"", "\""), sniff("a,b\n1,\"x,y\"\n2,z\n"));
        }

        @Test
        void testSingleQuoted() {
            assertEquals(new Sniffed(",", "'", "'"), sniff("a,b\n1,'x,y'\n2,'z'\n"));
        }

        @Test
        void testALineBreakInsideQuotesKeepsTheQuote() {
            assertEquals(new Sniffed(",", "\"", "\""), sniff("s\n\"x\ry\"\n"));
        }

        @Test
        void testBackslashEscaped() {
            assertEquals(new Sniffed(",", "\"", "\\"), sniff("a,b\n1,\"x\\\"y\"\n2,\"z\"\n"));
        }
    }

    @Nested
    class TheSample {

        @Test
        void testFewerThanTwoRecordsGiveTheDefaults() {
            assertEquals(new Sniffed(",", "\"", "\""), sniff("a\n"));
            assertEquals(new Sniffed(",", "\"", "\""), sniff("a;b"));
        }

        @Test
        void testAPartialLastRecordIsLeftOut() {
            // The second line is cut off in a sample that is not the whole file.
            assertEquals(";", new Sniffer(CSVOptions.defaults(), Dialect.none(), Sniffer.NONE)
                    .sniff("a;b\n1;x\n2;\"y", false).value().delimiter());
            // Counted, the cut last record would be wider than the rest and refuse the semicolon.
            assertEquals(";", new Sniffer(CSVOptions.defaults(), Dialect.none(), Sniffer.NONE)
                    .sniff("a;b\n1;x\n2;y;z;w", false).value().delimiter());
        }

        @Test
        void testTheRecordCountBoundsTheSample() {
            // Over the whole text the comma gives five rows of one field; DuckDB picks the pipe, skipping the first
            // two rows as notes, which this does not do, so no row is dropped.
            final var text = "a;b\n1;x\nc|d|e\n2|y|z\n3|w|v\n";
            assertEquals(",", sniff(text).delimiter());
            assertEquals(";", sniff(text, CSVOptions.builder().sample(2).build()).delimiter());
        }

        @Test
        void testALaterRowWithMoreFieldsRefusesTheCandidate() {
            // The semicolon gives three rows of two and one of three. DuckDB takes the semicolon and reads the
            // first rows as notes.
            final var text = "a;b\n1;x\n2;y\n3;y;z\n";
            assertEquals(",", sniff(text).delimiter());
            assertEquals(";", sniff(text, CSVOptions.builder().ragged(true).build()).delimiter());
            // The semicolon quotes, so it would come first, but its last row is wider: it is refused.
            assertEquals(",", sniff("a;b\n\"x\";1\n2;y\n3;y;z\n").delimiter());
        }

        @Test
        void testCommentLinesAreNoRecords() {
            assertEquals(";", sniff("# x,y,z\na;b\n1;x\n", CSVOptions.builder().comment("#").build()).delimiter());
        }

        @Test
        void testTheCapsAreLimits() {
            final var none = Dialect.none();
            failsWith(new Sniffer(CSVOptions.builder().maxColumns(4).build(), none, Sniffer.NONE)
                    .sniff("a" + ",".repeat(10) + "\n1\n", true), Kind.LIMIT, "maxColumns (4)");
            failsWith(new Sniffer(CSVOptions.builder().maxRecordBytes(10).build(), none, Sniffer.NONE)
                    .sniff("x".repeat(100) + "\n1\n", true), Kind.LIMIT, "maxRecordBytes (10)");
        }
    }

    @Nested
    class AFixedDimensionIsNotDetected {

        @Test
        void testAFixedDelimiter() {
            assertEquals(",", sniff("a;b\n1;x\n", new Dialect(",", null, null, null)).delimiter());
        }

        @Test
        void testAFixedQuote() {
            assertEquals("\"", sniff("a,b\n1,'x,y'\n", new Dialect(null, "\"", null, null)).quote());
        }

        @Test
        void testAFixedEscape() {
            assertEquals("\"", sniff("a,b\n1,\"x\\\"y\"\n2,\"z\"\n", new Dialect(null, null, "\"", null)).escape());
        }
    }

    @Test
    void testApplyKeepsTheOtherOptions() {
        final var sniffer = new Sniffer(CSVOptions.builder().skipRows(1).header(false).build(), Dialect.none(),
                Sniffer.NONE);
        final var options = sniffer.apply(sniffer.sniff("x|y|z\na;b\n1;x\n", true).value(), null);
        assertEquals(";", options.delimiter());
        assertEquals(1, options.skipRows());
        assertEquals(false, options.header());
        assertEquals("\n", options.terminator());
    }

    static Stream<Arguments> dialects() {
        return Stream.of(
                // The quote in the last row is past the sample, so it is text.
                Arguments.of("a;b\n1;x\n2;\"y\n", "a;b\n1;x\n", List.of(List.of(1L, "x"), List.of(2L, "\"y"))),
                Arguments.of("a,b\n1,'x,y'\n2,'z'\n", null, List.of(List.of(1L, "x,y"), List.of(2L, "z"))),
                Arguments.of("a,b\n1,\"x\\\"y\"\n2,\"z\"\n", null, List.of(List.of(1L, "x\"y"), List.of(2L, "z"))),
                Arguments.of("a,b\r\n1,x\r\n2,y\r\n", null, List.of(List.of(1L, "x"), List.of(2L, "y"))));
    }

    @ParameterizedTest
    @MethodSource("dialects")
    void testEachDetectedDialectReads(final String text, final String sample, final List<List<Object>> rows) {
        final var sniffer = new Sniffer(CSVOptions.defaults(), Dialect.none(), Sniffer.NONE);
        final var options = sniffer.apply(sniffer.sniff(sample == null ? text : sample, true).value(), null);
        assertEquals(rows, values(text, options));
    }

    @Nested
    class TheHeaderAsDuckDBDetectsIt {

        private static boolean header(final String text, final Dialect hints, final CSVOptions options) {
            final var sniffer = new Sniffer(options, hints, Sniffer.NONE);
            return sniffer.header(text, sniffer.sniff(text, true).value(), true).value();
        }

        private static boolean header(final String text) {
            return header(text, Dialect.none(), CSVOptions.defaults());
        }

        static Stream<Arguments> headers() {
            return Stream.of(Arguments.of("NumbersAreData", "1,2\n3,4\n5,6\n", false),
                    Arguments.of("AllTextIsAHeader", "x,y\nz,w\nu,v\n", true),
                    Arguments.of("ANameOverIntegersIsAHeader", "a,b\n1,x\n2,y\n", true),
                    Arguments.of("AFractionOverIntegersIsAHeader", "1.5,x\n2,y\n3,z\n", true),
                    Arguments.of("ANameOverDatesIsAHeader", "id,2024-01-01\n1,2024-02-01\n2,2024-03-01\n", true),
                    Arguments.of("AnEmptyCellReadsAsItsType", ",x\n1,y\n2,z\n", false),
                    Arguments.of("AQuotedNameIsAHeader", "\"a\",b\n1,x\n", true),
                    Arguments.of("BooleansAreData", "true,1\nfalse,2\n", false),
                    // One record is a header when every cell is text, as DuckDB 1.5.5 reads it; Dart takes any.
                    Arguments.of("OneRecordOfTextIsAHeader", "a,b\n", true),
                    Arguments.of("OneRecordOfNumbersIsData", "1,2\n", false),
                    Arguments.of("OneRecordWithANumberIsData", "a,1\n", false));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("headers")
        void testTheHeader(final String name, final String text, final boolean expected) {
            assertEquals(expected, header(text));
        }

        @Test
        void testAFixedHeaderIsNotDetected() {
            assertTrue(header("1,2\n3,4\n", new Dialect(null, null, null, true), CSVOptions.defaults()));
            assertEquals(false, header("a,b\n1,x\n", new Dialect(null, null, null, false), CSVOptions.defaults()));
        }

        @Test
        void testSkippedRowsTakeNoPart() {
            assertEquals(false, header("junk\n1,2\n3,4\n", Dialect.none(), CSVOptions.builder().skipRows(1).build()));
        }

        @Test
        void testALaterCellCannotFailTheRead() {
            // The second column is BIGINT in the rows after the first, as the reader infers them; the header
            // detection reads no further.
            final var sniffer = new Sniffer(CSVOptions.defaults(), Dialect.none(), Sniffer.NONE);
            final var text = "a,b\n1,2\n3,x\n";
            final var dialect = sniffer.sniff(text, true).value();
            assertTrue(sniffer.header(text, dialect, true).value());
            final var table = new CSVReader(sniffer.apply(dialect, true)).read(text, ScanOptions.defaults()).value();
            assertEquals(List.of("a", "b"), table.schema().names());
        }
    }

    @Nested
    class TheReaderSniff {

        private final MemoryStorage storage = new MemoryStorage();

        private Location file(final String name, final String text) {
            final var location = Location.parse("mem://s/" + name).value();
            storage.publish(location, text.getBytes(StandardCharsets.UTF_8)).value();
            return location;
        }

        private Result<CSVOptions, ErrorDetails> sniff(final Location location, final CSVOptions options,
                final Dialect hints) {
            return CSVReader.sniff(storage, location, options, hints);
        }

        @Test
        void testDetectsWithTheHintsFixedAndTheOtherOptionsKept() {
            final var semi = file("semi.csv", "a;b\n1;x\n2;y\n");
            final var options = sniff(semi, CSVOptions.builder().comment("#").strict(false).build(), Dialect.none())
                    .value();
            assertEquals(";", options.delimiter());
            assertTrue(options.header());
            assertEquals("#", options.comment());
            assertFalse(options.strict());
            final var numbers = file("numbers.csv", "1|2\n3|4\n");
            final var detected = sniff(numbers, CSVOptions.defaults(), Dialect.none()).value();
            assertEquals("|", detected.delimiter());
            assertFalse(detected.header());
            final var fixed = sniff(numbers, CSVOptions.defaults(), new Dialect(",", null, null, true)).value();
            assertEquals(",", fixed.delimiter());
            assertTrue(fixed.header());
            failsWith(sniff(Location.parse("mem://s/none.csv").value(), CSVOptions.defaults(), Dialect.none()),
                    Kind.MISSING, "");
            failsWith(sniff(semi, CSVOptions.builder().delimiter("||").build(), Dialect.none()), Kind.INVALID,
                    "CSVOptions.delimiter must be exactly one character");
        }

        @Test
        void testAReadWithoutSniffReadsAsToday() {
            final var semi = file("semi.csv", "a;b\n1;x\n2;y\n");
            final var plain = new CSVReader(CSVOptions.defaults()).read(storage, semi, ScanOptions.defaults());
            assertEquals(List.of("a;b"), plain.value().schema().names());
            final var options = sniff(semi, CSVOptions.defaults(), Dialect.none()).value();
            final var sniffed = new CSVReader(options).read(storage, semi, ScanOptions.defaults());
            assertEquals(List.of("a", "b"), sniffed.value().schema().names());
        }

        @Test
        void testTheCheckRunsOncePerCandidate() {
            final var plain = file("plain.csv", "a,b\n1,x\n");
            final var calls = new AtomicInteger();
            final Supplier<Result<Void, ErrorDetails>> check = () -> {
                calls.incrementAndGet();
                return Result.ok(null);
            };
            Sniffer.detect(storage, plain, CSVOptions.defaults(), Dialect.none(), check).value();
            assertEquals(Sniffer.PAIRS.size() * Sniffer.DELIMITERS.size(), calls.get());
            calls.set(0);
            Sniffer.detect(storage, plain, CSVOptions.defaults(), new Dialect(",", null, null, null), check).value();
            assertEquals(Sniffer.PAIRS.size(), calls.get());
            // A failed check, a passed deadline, ends the sniff with its Err.
            failsWith(Sniffer.detect(storage, plain, CSVOptions.defaults(), Dialect.none(),
                    () -> Result.fail(Kind.TIMEOUT, "past the deadline")), Kind.TIMEOUT, "past the deadline");
        }

        @Test
        void testASampleLongerThanTheLimitEndsAtALineEnding() {
            // The last line past 8 MiB holds a semicolon; it is left out.
            final var line = "x".repeat(99) + ",y\n";
            final var text = line.repeat(Sniffer.LIMIT / line.length() + 1) + "a;b;c;d\n";
            assertEquals(",", sniff(file("long.csv", text), CSVOptions.builder().sample(Integer.MAX_VALUE).build(),
                    Dialect.none()).value().delimiter());
        }

        @Test
        void testTheRecordCountEndsTheRead() {
            // A file of four chunks: two records and the header are in the first, so it is the only one read.
            final var reads = new AtomicInteger();
            final var counted = new MemoryStorage((operation, _) -> {
                if (operation == Operation.READ) {
                    reads.incrementAndGet();
                }
                return Optional.empty();
            });
            final var location = Location.parse("mem://s/long.csv").value();
            counted.put(location, "a;b\n" + "1;x\n".repeat(50_000)).value();
            final var options = CSVReader.sniff(counted, location, CSVOptions.builder().sample(2).build(),
                    Dialect.none()).value();
            assertEquals(";", options.delimiter());
            assertEquals(1, reads.get());
        }

        @Test
        void testAByteOrderMarkIsDropped() {
            // Kept, the mark would make the first cell text over a column of numbers: a header.
            final var options = sniff(file("bom.csv", "\uFEFF1;2\n3;4\n"), CSVOptions.defaults(), Dialect.none())
                    .value();
            assertEquals(";", options.delimiter());
            assertFalse(options.header());
        }
    }

    @Nested
    @Tag("hostile")
    class Hostile {

        private final MemoryStorage storage = new MemoryStorage();

        private Location file(final String text) {
            final var location = Location.parse("mem://s/hostile.csv").value();
            storage.publish(location, text.getBytes(StandardCharsets.UTF_8)).value();
            return location;
        }

        @Test
        void testEightMebibytesWithNoLineBreak() {
            final var location = file("x".repeat(8 << 20));
            final var result = assertTimeoutPreemptively(Duration.ofSeconds(5),
                    () -> CSVReader.sniff(storage, location, CSVOptions.defaults(), Dialect.none()));
            if (!result.ok()) {
                assertEquals(Kind.LIMIT, result.error().kind());
            }
        }

        @Test
        void testTwoThousandFortyEightDelimitersPerLine() {
            final var location = file((",".repeat(2048) + "\n").repeat(1000));
            final var result = assertTimeoutPreemptively(Duration.ofSeconds(5),
                    () -> CSVReader.sniff(storage, location, CSVOptions.defaults(), Dialect.none()));
            failsWith(result, Kind.LIMIT, "maxColumns (2048)");
        }
    }
}
