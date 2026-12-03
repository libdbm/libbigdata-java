package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the json format's registration and {@link JSONScan}.
 */
class JSONFormatTests {

    private final MemoryStorage storage = new MemoryStorage();
    @TempDir
    Path directory;

    private static List<String> names(final Table table) {
        return table.schema().fields().stream().map(Field::name).toList();
    }

    private Location put(final String name, final String text) {
        final var location = Location.parse("mem://n/" + name).value();
        assertTrue(storage.publish(location, text.getBytes(StandardCharsets.UTF_8)).ok());
        return location;
    }

    @Test
    void testTheInstalledFormatsIncludeJSON() {
        final var installed = Formats.installed();
        assertTrue(installed.names().containsAll(List.of("csv", "json")), installed.names().toString());
        final var format = new JSONFormat();
        assertEquals("json", format.name());
        assertEquals(Set.of("json", "jsonl", "ndjson"), format.extensions());
    }

    @Test
    void testEachExtensionOpensAJSONScanInItsMode() {
        final var array = put("a.json", "[{\"a\":1},{\"a\":2}]");
        final var lines = put("a.jsonl", "{\"a\":1}\n{\"a\":2}\n{\"a\":3}");
        final var newline = put("a.ndjson", "{\"a\":1}");
        for (final var location : List.of(array, lines, newline)) {
            final var scan = Formats.installed().open(storage, location, Context.empty()).value();
            assertInstanceOf(JSONScan.class, scan, location.toString());
            assertEquals("JSON", scan.label());
        }
        final var installed = Formats.installed();
        assertEquals(2, installed.open(storage, array, Context.empty()).value().read(ScanOptions.defaults())
                .value().size());
        assertEquals(3, installed.open(storage, lines, Context.empty()).value().read(ScanOptions.defaults())
                .value().size());
        assertEquals(1, installed.open(storage, newline, Context.empty()).value().read(ScanOptions.defaults())
                .value().size());
    }

    // #7 projection honored by JSON scan read()

    @Test
    void testReadProjectionReturnsOnlyTheProjectedColumns() throws IOException {
        final var path = directory.resolve("w.json");
        Files.writeString(path, "[{\"a\":1,\"b\":2,\"c\":3}]");
        final var scan = Formats.installed().open(new LocalStorage(), Location.file(path.toString()),
                Context.empty()).value();
        final var table = scan.read(ScanOptions.builder().projection(List.of("a", "c")).build()).value();
        assertEquals(List.of("a", "c"), names(table));
    }

    @Test
    void testAMissingProjectedColumnIsInvalid() {
        final var location = put("a.json", "[{\"a\":1}]");
        final var scan = JSONScan.of(storage, location, JSONOptions.defaults());
        assertEquals(Kind.INVALID, scan.read(ScanOptions.builder().projection(List.of("z")).build()).error()
                .kind());
        try (var batches = scan.batches(10, List.of("z"), null)) {
            assertEquals(Kind.INVALID, batches.toList().getLast().error().kind());
        }
    }

    @Test
    void testTheSchemaComesFromALeadingBatch() {
        final var location = put("a.json", "[{\"a\":1,\"b\":\"x\"}]");
        final var schema = JSONScan.of(storage, location, JSONOptions.defaults()).schema().value().orElseThrow();
        assertEquals(List.of("a", "b"), schema.fields().stream().map(Field::name).toList());
        assertEquals(Optional.empty(), JSONScan.of(storage, put("e.json", "[]"), JSONOptions.defaults()).schema()
                .value());
    }

    @Test
    void testBatchesPushTheProjectionDown() {
        final var location = put("a.json", "[{\"a\":1,\"b\":2},{\"a\":3,\"b\":4}]");
        try (var batches = JSONScan.of(storage, location, JSONOptions.defaults()).batches(1, List.of("b"), null)) {
            final var tables = batches.map(Result::value).toList();
            assertEquals(2, tables.size());
            assertEquals(List.of("b"), names(tables.getFirst()));
        }
    }

    @Test
    void testTheReadCapsAndLimitApply() {
        final var location = put("a.json", "[{\"a\":1},{\"a\":2},{\"a\":3}]");
        final var scan = JSONScan.of(storage, location, JSONOptions.defaults());
        assertEquals(Kind.LIMIT, scan.read(ScanOptions.builder().maxRows(1L).build()).error().kind());
        assertEquals(2, scan.read(ScanOptions.builder().limit(2).build()).value().size());
    }
}
