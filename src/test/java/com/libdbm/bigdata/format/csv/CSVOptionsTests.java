package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that {@code copyWith} can clear nullable options, and the options' contract: the values
 * {@link CSVOptions#check} rejects, which each reader and writer entry point reports before reading or
 * writing anything.
 */
class CSVOptionsTests {

    /**
     * Asserts {@code batches} is one Err of kind INVALID with {@code message}.
     */
    private static void only(final Stream<Result<Table, ErrorDetails>> batches, final String message) {
        try (batches) {
            final var all = batches.toList();
            assertEquals(1, all.size());
            failsWith(all.getFirst(), Kind.INVALID, message);
        }
    }

    @Test
    void testTheDefaults() {
        final var options = CSVOptions.defaults();
        assertEquals(",", options.delimiter());
        assertEquals("\"", options.quote());
        assertEquals("\"", options.escape());
        assertEquals("\n", options.terminator());
        assertTrue(options.header());
        assertNull(options.names());
        // Only an empty unquoted field.
        assertEquals(Set.of(""), options.nulls());
        assertNull(options.sentinel());
        assertTrue(options.skipBlank());
        assertFalse(options.trim());
        assertNull(options.maxRows());
        assertEquals(16 << 20, options.maxRecordBytes());
        assertEquals(2048, options.maxColumns());
        assertNull(options.maxFileBytes());
        assertEquals(0, options.skipRows());
        assertTrue(options.infer());
        assertEquals(1000, options.sample());
        assertEquals("utf-8", options.encoding());
        assertNull(options.comment());
        assertFalse(options.ragged());
        assertNull(options.date());
        assertNull(options.timestamp());
        assertEquals(".", options.decimal());
        assertNull(options.grouping());
        assertNull(options.schema());
        assertTrue(options.strict());
        assertEquals(options, CSVOptions.builder().build());
    }

    // copyWith can clear nullable options (finding 12)

    @Test
    void testThePresets() {
        final var european = CSVOptions.european();
        assertEquals(";", european.delimiter());
        assertEquals(",", european.decimal());
        assertEquals(".", european.grouping());
    }

    @Test
    void testAnExplicitNullClearsASetOption() {
        final var base = CSVOptions.builder().maxRows(100L).grouping(",").build();
        final var cleared = base.toBuilder().maxRows(null).grouping(null).build();
        assertNull(cleared.maxRows());
        assertNull(cleared.grouping());
    }

    @Test
    void testAnOmittedOptionIsRetained() {
        final var base = CSVOptions.builder().maxRows(100L).maxFileBytes(500L).build();
        final var same = base.toBuilder().delimiter(";").build();
        assertEquals(100L, same.maxRows());
        assertEquals(500L, same.maxFileBytes());
        assertEquals(";", same.delimiter());
    }

    @Test
    void testANewValueStillReplacesTheOld() {
        assertEquals(7L, CSVOptions.builder().maxRows(100L).build().toBuilder().maxRows(7L).build().maxRows());
    }

    @Test
    void testToBuilderRoundTrips() {
        final var options = CSVOptions.european().toBuilder().comment("#").sentinel("\\N").names(List.of("a"))
                .ragged(true).date("dd.MM.yyyy").build();
        assertEquals(options, options.toBuilder().build());
        for (final var preset : List.of(CSVOptions.european(), CSVOptions.defaults())) {
            assertEquals(preset, preset.toBuilder().build());
        }
    }

    // check

    @Test
    void testTheOptionsCopyTheirCollections() {
        final var names = new ArrayList<>(List.of("a"));
        final var options = CSVOptions.builder().names(names).build();
        names.add("b");
        assertEquals(List.of("a"), options.names());
        final var nulls = new HashSet<>(Set.of("-"));
        final var copied = CSVOptions.builder().nulls(nulls).build();
        nulls.add("?");
        assertEquals(Set.of("-"), copied.nulls());
    }

    @Test
    void testAMultiCharacterOrEmptyControlCharacterIsRejected() {
        failsWith(CSVOptions.builder().delimiter("||").build().check(), Kind.INVALID,
                "CSVOptions.delimiter must be exactly one character (got \"||\")");
        failsWith(CSVOptions.builder().delimiter("").build().check(), Kind.INVALID,
                "CSVOptions.delimiter must be exactly one character (got \"\")");
        failsWith(CSVOptions.builder().quote("''").build().check(), Kind.INVALID,
                "CSVOptions.quote must be exactly one character (got \"''\")");
        failsWith(CSVOptions.builder().escape("ab").build().check(), Kind.INVALID,
                "CSVOptions.escape must be exactly one character (got \"ab\")");
        assertTrue(CSVOptions.defaults().check().ok());
    }

    // An empty quote or escape is none, which a read takes; the sniffer detects it for a file that never quotes.
    @Test
    void testAnEmptyQuoteReadsEveryQuoteAsText() {
        final var options = CSVOptions.builder().quote("").escape("").build();
        assertTrue(options.check().ok());
        final var table = new CSVReader(options).read("a,b\n\"x,\"y\"\n", ScanOptions.defaults()).value();
        assertEquals(List.of(Map.of("a", "\"x", "b", "\"y\"")), table.rows());
        // With a quote and no escape, a quoted field holds every character up to the next quote.
        final var unescaped = CSVOptions.builder().escape("").build();
        assertTrue(unescaped.check().ok());
        assertEquals(List.of(Map.of("a", "x\\", "b", "y")), new CSVReader(unescaped).read("a,b\n\"x\\\",y\n",
                ScanOptions.defaults()).value().rows());
    }

    @Test
    void testAWriteRefusesAnEmptyQuoteOrEscape() {
        final var table = Table.rows("t", List.of(Map.of("a", "x"))).value();
        failsWith(new CSVWriter(CSVOptions.builder().quote("").build()).text(table), Kind.INVALID,
                "CSVOptions.quote must be exactly one character for a write");
        failsWith(new CSVWriter(CSVOptions.builder().escape("").build()).text(table), Kind.INVALID,
                "CSVOptions.escape must be exactly one character for a write");
        failsWith(new CSVWriter(CSVOptions.builder().quote("").build()).write(new ByteArrayOutputStream(),
                Stream.of(Result.ok(table))), Kind.INVALID,
                "CSVOptions.quote must be exactly one character for a write");
        failsWith(new CSVWriter(CSVOptions.builder().quote("").build()).write(new MemoryStorage(),
                Location.parse("mem://n/w.csv").value(), table), Kind.INVALID,
                "CSVOptions.quote must be exactly one character for a write");
    }

    @Test
    void testANullSentinelMustBeNonEmptyAndHoldNoControlCharacter() {
        for (final var sentinel : List.of("", "a,b", "\"x", "x\ny", "x\r")) {
            failsWith(CSVOptions.builder().sentinel(sentinel).build().check(), Kind.INVALID, "CSVOptions.sentinel \""
                    + sentinel + "\" must be non-empty and contain no delimiter, quote, escape, comment, or newline "
                    + "character");
        }
        assertTrue(CSVOptions.builder().sentinel("\\N").build().check().ok());
    }

    // The writer writes the sentinel unquoted, so one holding the comment text could start a comment line.
    @Test
    void testANullSentinelHoldingTheCommentIsInvalid() {
        failsWith(CSVOptions.builder().comment("#").sentinel("#n").build().check(), Kind.INVALID,
                "CSVOptions.sentinel \"#n\" must be non-empty and contain no delimiter, quote, escape, comment, or "
                        + "newline character");
        assertTrue(CSVOptions.builder().sentinel("#n").build().check().ok());
    }

    @Test
    void testASchemaColumnOfATypeCSVCannotHoldIsRejected() {
        for (final var type : List.of(DataType.BINARY, DataType.LIST, DataType.MAP, DataType.STRUCT, DataType.NULL)) {
            final var schema = new Schema(List.of(Field.of("a", DataType.STRING), Field.of("b", type)));
            failsWith(CSVOptions.builder().schema(schema).build().check(), Kind.INVALID,
                    "A CSV column cannot be " + type);
        }
        final var held = new Schema(List.of(Field.of("a", DataType.STRING), Field.of("b", DataType.DECIMAL)));
        assertTrue(CSVOptions.builder().schema(held).build().check().ok());
    }

    @Test
    void testTheFirstFailingOptionIsReported() {
        final var options = CSVOptions.builder().quote("''").sentinel("").build();
        failsWith(options.check(), Kind.INVALID, "CSVOptions.quote must be exactly one character (got \"''\")");
    }

    @Test
    void testEveryReaderEntryPointReturnsTheErrBeforeReading() {
        // The file is absent, so an Err of kind MISSING would mean the read was attempted.
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://n/absent.csv").value();
        final var bad = CSVOptions.builder().delimiter("||").build();
        final var reader = new CSVReader(bad);
        final var message = "CSVOptions.delimiter must be exactly one character (got \"||\")";
        // Empty text is otherwise an empty table without being parsed.
        failsWith(reader.read("", ScanOptions.defaults()), Kind.INVALID, message);
        failsWith(reader.read("a\n1", ScanOptions.defaults()), Kind.INVALID, message);
        failsWith(reader.read(storage, location, ScanOptions.defaults()), Kind.INVALID, message);
        failsWith(new CSVReader(bad.toBuilder().terminator("\r\n").build()).read(storage, location,
                ScanOptions.defaults()), Kind.INVALID, message);
        only(reader.batches(storage, location, 10, ScanOptions.defaults()), message);
        // And with a custom terminator.
        only(new CSVReader(bad.toBuilder().terminator("\r\n").build()).batches(storage, location, 10,
                ScanOptions.defaults()), message);
        final var scan = CSVScan.builder(storage, location).options(bad).build();
        failsWith(scan.schema(), Kind.INVALID, message);
        only(scan.batches(10, null, null), message);
        failsWith(scan.read(ScanOptions.defaults()), Kind.INVALID, message);
    }

    @Test
    void testEveryWriterEntryPointReturnsTheErrBeforeWriting() {
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://n/t.csv").value();
        final var writer = new CSVWriter(CSVOptions.builder().sentinel("").build());
        final var message = "CSVOptions.sentinel \"\" must be non-empty and contain no delimiter, quote, escape, "
                + "comment, or newline character";
        final var table = Table.rows("t", List.<Map<String, Object>>of(Map.of("a", 1L))).value();
        failsWith(writer.text(table), Kind.INVALID, message);
        failsWith(writer.write(storage, location, table), Kind.INVALID, message);
        failsWith(writer.write(storage, location, Stream.of(Result.ok(table))), Kind.INVALID, message);
        failsWith(storage.open(location), Kind.MISSING);
        final var sink = new ByteArrayOutputStream();
        failsWith(writer.write(sink, Stream.of(Result.ok(table))), Kind.INVALID, message);
        assertEquals(0, sink.size());
    }

    @Test
    void testAReadWithASchemaColumnCSVCannotHoldIsAnErr() {
        // Without the check, building the column throws IllegalArgumentException mid-read.
        final var schema = new Schema(List.of(Field.of("a", DataType.BINARY)));
        failsWith(new CSVReader(CSVOptions.builder().schema(schema).build()).read("a\nx", ScanOptions.defaults()),
                Kind.INVALID, "A CSV column cannot be binary");
    }

    @Test
    void testIsNullMatchesTheEmptyTextANullTokenOrTheSentinel() {
        final var options = CSVOptions.builder().nulls(Set.of("", "NULL")).sentinel("\\N").build();
        assertTrue(options.isNull("NULL"));
        assertTrue(options.isNull("\\N"));
        // An empty field is NULL, as DuckDB and PostgreSQL read it.
        assertTrue(options.isNull(""));
        assertFalse(options.isNull("none"));
    }
}
