package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link JSONOptions}: the defaults and presets, and the range {@link JSONOptions#check}
 * holds every option to, which each reader and writer entry point reports before reading or writing anything.
 */
class JSONOptionsTests {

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
        final var options = JSONOptions.defaults();
        assertFalse(options.lines());
        // Off.
        assertFalse(options.flatten());
        assertEquals(".", options.separator());
        assertEquals(3, options.depth());
        assertTrue(options.infer());
        assertEquals(1000, options.sample());
        assertFalse(options.expand());
        assertFalse(options.pretty());
        assertTrue(options.nulls());
        assertEquals("utf-8", options.encoding());
        assertTrue(options.strict());
        assertEquals(16 << 20, options.maxRecordBytes());
        assertEquals(2048, options.maxColumns());
        assertEquals(options, JSONOptions.builder().build());
    }

    @Test
    void testThePresets() {
        assertTrue(JSONOptions.ndjson().lines());
        final var indented = JSONOptions.indented();
        assertTrue(indented.pretty());
        assertFalse(indented.lines());
    }

    @Test
    void testToBuilderRoundTripsEveryField() {
        final var options = JSONOptions.builder().lines(true).flatten(false).separator("_").depth(5).infer(false)
                .sample(10).expand(true).pretty(true).nulls(false).encoding("latin1").strict(false)
                .maxRecordBytes(1024).build();
        assertEquals(options, options.toBuilder().build());
        for (final var preset : List.of(JSONOptions.ndjson(), JSONOptions.indented())) {
            assertEquals(preset, preset.toBuilder().build());
        }
    }

    @Test
    void testRequiredFieldsRejectNull() {
        assertThrows(NullPointerException.class, () -> JSONOptions.builder().separator(null).build());
        assertThrows(NullPointerException.class, () -> JSONOptions.builder().encoding(null).build());
    }

    @Test
    void testCheckRejectsValuesOutOfRange() {
        failsWith(JSONOptions.builder().sample(0).build().check(), Kind.INVALID,
                "JSONOptions.sample must be at least 1 (got 0)");
        failsWith(JSONOptions.builder().sample(-5).build().check(), Kind.INVALID,
                "JSONOptions.sample must be at least 1 (got -5)");
        failsWith(JSONOptions.builder().limit(0).build().check(), Kind.INVALID,
                "JSONOptions.limit must be at least 1 (got 0)");
        failsWith(JSONOptions.builder().depth(-1).build().check(), Kind.INVALID,
                "JSONOptions.depth must be at least 0 (got -1)");
        failsWith(JSONOptions.builder().maxRecordBytes(0).build().check(), Kind.INVALID,
                "JSONOptions.maxRecordBytes must be at least 1 (got 0)");
        failsWith(JSONOptions.builder().maxRecordBytes(-1).build().check(), Kind.INVALID,
                "JSONOptions.maxRecordBytes must be at least 1 (got -1)");
        failsWith(JSONOptions.builder().maxColumns(0).build().check(), Kind.INVALID,
                "JSONOptions.maxColumns must be at least 1 (got 0)");
    }

    @Test
    void testCheckAcceptsTheBoundaryValues() {
        assertTrue(JSONOptions.defaults().check().ok());
        assertTrue(JSONOptions.builder().sample(1).build().check().ok());
        assertTrue(JSONOptions.builder().limit(1).build().check().ok());
        assertTrue(JSONOptions.builder().depth(0).build().check().ok());
        assertTrue(JSONOptions.builder().maxRecordBytes(1).build().check().ok());
        assertTrue(JSONOptions.builder().separator("").build().check().ok());
    }

    @Test
    void testEveryReaderEntryPointReturnsTheErrBeforeReading() {
        // The file is absent, so an Err of kind MISSING would mean the read was attempted.
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://n/absent.json").value();
        final var bad = JSONOptions.builder().sample(0).build();
        final var reader = new JSONReader(bad);
        final var message = "JSONOptions.sample must be at least 1 (got 0)";
        failsWith(reader.read("[{\"a\":1}]", ScanOptions.defaults()), Kind.INVALID, message);
        final var bytes = "[{\"a\":1}]".getBytes(StandardCharsets.UTF_8);
        final var stream = new ByteArrayInputStream(bytes);
        failsWith(reader.read(stream, ScanOptions.defaults()), Kind.INVALID, message);
        assertEquals(bytes.length, stream.available());
        failsWith(reader.read(storage, location, ScanOptions.defaults()), Kind.INVALID, message);
        failsWith(reader.read(storage, location, ScanOptions.builder().maxRows(null).maxBytes(null).build()),
                Kind.INVALID, message);
        only(reader.batches(storage, location, 10, ScanOptions.defaults(), null), message);
        final var scan = JSONScan.of(storage, location, bad);
        failsWith(scan.schema(), Kind.INVALID, message);
        only(scan.batches(10, null, null), message);
        failsWith(scan.read(ScanOptions.defaults()), Kind.INVALID, message);
    }

    /**
     * An option out of its range is invalid, and the error names it.
     */
    @Test
    void testAnOptionOutOfItsRangeIsInvalidNamingIt() {
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://n/t.json").value();
        assertTrue(storage.publish(location, "[{\"a\":1}]".getBytes(StandardCharsets.UTF_8)).ok());
        for (final var entry : List.of(Map.entry("sample", JSONOptions.builder().sample(0).build()),
                Map.entry("limit", JSONOptions.builder().limit(0).build()),
                Map.entry("depth", JSONOptions.builder().depth(-1).build()),
                Map.entry("maxRecordBytes", JSONOptions.builder().maxRecordBytes(0).build()))) {
            final var reader = new JSONReader(entry.getValue());
            final var message = "JSONOptions." + entry.getKey() + " must be at least";
            assertTrue(failsWith(reader.read(storage, location, ScanOptions.defaults()), Kind.INVALID).message()
                    .startsWith(message), entry.getKey());
            try (var batches = reader.batches(storage, location, 10, ScanOptions.defaults(), null)) {
                assertTrue(failsWith(batches.findFirst().orElseThrow(), Kind.INVALID).message().startsWith(message));
            }
        }
    }

    @Test
    void testABatchSizeBelowOneIsAnErrBeforeReading() {
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://n/absent.json").value();
        final var reader = new JSONReader(JSONOptions.defaults());
        only(reader.batches(storage, location, 0, ScanOptions.defaults(), null),
                "The batch size must be at least 1: 0");
    }

    @Test
    void testEveryWriterEntryPointReturnsTheErrBeforeWriting() {
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://n/t.json").value();
        final var writer = new JSONWriter(JSONOptions.builder().depth(-1).build());
        final var message = "JSONOptions.depth must be at least 0 (got -1)";
        final var table = Table.rows("t", List.<Map<String, Object>>of(Map.of("a", 1L))).value();
        failsWith(writer.text(table), Kind.INVALID, message);
        failsWith(writer.write(storage, location, table), Kind.INVALID, message);
        failsWith(writer.write(storage, location, Stream.of(Result.ok(table))), Kind.INVALID, message);
        failsWith(storage.open(location), Kind.MISSING);
        final var sink = new ByteArrayOutputStream();
        failsWith(writer.write(sink, Stream.of(Result.ok(table))), Kind.INVALID, message);
        assertEquals(0, sink.size());
    }
}
