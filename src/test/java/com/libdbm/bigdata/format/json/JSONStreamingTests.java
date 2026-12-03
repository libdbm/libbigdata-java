package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests reading JSON files, whole or in batches, including the file forms of the cases {@link JSONReaderTests} reads
 * as text. Reads with no other arguments go through {@link JSONReader} directly.
 */
class JSONStreamingTests {

    /**
     * The default batch size.
     */
    private static final int SIZE = 10000;
    /**
     * 'extra' first appears at record index 3, beyond a 2-record sample.
     */
    private static final String LATE = String.join("\n", "{\"id\":0}", "{\"id\":1}", "{\"id\":2}",
            "{\"id\":3,\"extra\":\"late\"}", "{\"id\":4}");
    private static final JSONOptions SAMPLED = JSONOptions.builder().lines(true).sample(2).build();
    private static final JSONOptions PINNED = JSONOptions.builder().lines(true).sample(1).build();
    @TempDir
    private Path directory;

    private static Result<Table, ErrorDetails> attempt(final JSONOptions options, final Location location,
            final ScanOptions scan) {
        return new JSONReader(options).read(new LocalStorage(), location, scan);
    }

    private static Result<Table, ErrorDetails> attempt(final JSONOptions options, final Location location) {
        return attempt(options, location, ScanOptions.defaults());
    }

    private static List<Result<Table, ErrorDetails>> stream(final JSONOptions options, final Location location,
            final int size, final Schema schema) {
        try (var batches = new JSONReader(options).batches(new LocalStorage(), location, size,
                ScanOptions.defaults(), schema)) {
            return batches.toList();
        }
    }

    private static List<Result<Table, ErrorDetails>> stream(final JSONOptions options, final Location location,
            final int size) {
        return stream(options, location, size, null);
    }

    /**
     * The batches, each of which must be Ok.
     */
    private static List<Table> batches(final JSONOptions options, final Location location, final int size,
            final Schema schema) {
        return stream(options, location, size, schema).stream().map(Result::value).toList();
    }

    private static List<Table> batches(final JSONOptions options, final Location location, final int size) {
        return batches(options, location, size, null);
    }

    /**
     * {@code DataFrameIO.readJsonBatches(location, batchSize: size)}.
     */
    private static List<Table> batches(final Location location, final int size) {
        return batches(JSONOptions.defaults(), location, size);
    }

    private static List<Map<String, Object>> rows(final List<Table> tables) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var table : tables) {
            rows.addAll(table.rows());
        }
        return rows;
    }

    private static List<Object> values(final List<Map<String, Object>> rows, final String name) {
        final var values = new ArrayList<Object>();
        for (final var row : rows) {
            values.add(row.get(name));
        }
        return values;
    }

    private static List<Object> column(final Table table, final String name) {
        final var column = table.column(name).value().orElseThrow();
        final var values = new ArrayList<Object>();
        for (var i = 0; i < table.size(); i++) {
            values.add(column.value(i));
        }
        return values;
    }

    // JSON values and shapes (the file forms)

    private static ErrorDetails last(final List<Result<Table, ErrorDetails>> results) {
        return results.getLast().error();
    }

    private static ScanOptions unbounded() {
        return ScanOptions.builder().maxRows(null).maxBytes(null).build();
    }

    // cross-record type conflict (inferred schema is not strict)

    private static Result<Table, ErrorDetails> streamed(final String text, final JSONOptions options) {
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://n/a.json").value();
        assertTrue(storage.publish(location, text.getBytes(StandardCharsets.UTF_8)).ok());
        try (var batches = new JSONReader(options).batches(storage, location, 100, ScanOptions.defaults(), null)) {
            return batches.reduce((first, last) -> last.ok() ? first : last).orElseThrow();
        }
    }

    // streaming

    private Location write(final String name, final String content) throws IOException {
        final var path = directory.resolve(name);
        Files.writeString(path, content, StandardCharsets.UTF_8);
        return Location.file(path.toString());
    }

    @Test
    void testIntegersBeyondInt64ReadExactly() throws IOException {
        final var array = "[{\"id\":12345678901234567890},{\"id\":1}]";
        final var lines = "{\"id\":12345678901234567890}\n{\"id\":1}\n";
        final var tables = List.of(attempt(JSONOptions.defaults(), write("a.json", array)).value(),
                attempt(JSONOptions.defaults(), write("a.jsonl", lines)).value());
        for (final var table : tables) {
            assertEquals(DataType.DECIMAL, table.schema().field("id").orElseThrow().type());
            final var text = new ArrayList<String>();
            for (final var row : table.rows()) {
                text.add(String.valueOf(row.get("id")));
            }
            assertEquals(List.of("12345678901234567890", "1"), text);
        }
    }

    @Test
    void testASingleTopLevelObjectReadsThroughEveryPath() throws IOException {
        final var object = "{\"a\":1,\"b\":\"x\"}";
        final var tables = List.of(attempt(JSONOptions.defaults(), write("o.json", object)).value(),
                attempt(JSONOptions.defaults(), write("p.json", object), ScanOptions.builder().maxRows(null).build())
                        .value());
        for (final var table : tables) {
            assertEquals(List.of(Map.of("a", 1L, "b", "x")), table.rows());
        }
    }

    @Test
    void testStreamingReadBatchesCoercesAConflictSpanningBatches() throws IOException {
        final var file = write("c.jsonl", "{\"x\": 1}\n{\"x\": \"a\"}\n{\"x\": 3}");
        final var rows = rows(batches(JSONOptions.ndjson(), file, 2));
        assertEquals(List.of("1", "a", "3"), values(rows, "x"));
    }

    @Test
    void testStreamsJSONLinesInBoundedBatchesWithAStableSchema() throws IOException {
        final var lines = IntStream.range(0, 250).mapToObj(i -> "{\"id\":" + i + ",\"name\":\"n" + i + "\"}")
                .collect(Collectors.joining("\n"));
        final var path = write("d.jsonl", lines);
        final var tables = batches(path, 100);
        assertEquals(3, tables.size());
        assertEquals(List.of(100, 100, 50), tables.stream().map(Table::size).toList());
        final var schemas = tables.stream()
                .map(table -> table.schema().fields().stream().map(field -> field.name() + ":" + field.type())
                        .collect(Collectors.joining(",")))
                .collect(Collectors.toSet());
        assertEquals(1, schemas.size(), "pinned schema across batches");
        final var ids = new ArrayList<Object>();
        for (final var table : tables) {
            ids.addAll(column(table, "id"));
        }
        assertEquals(IntStream.range(0, 250).mapToObj(i -> (Object) (long) i).toList(), ids);
    }

    @Test
    void testStrictDefaultThrowsOnAMalformedLineWithItsNumber() throws IOException {
        final var path = write("bad.jsonl", "{\"a\":1}\nnotjson\n{\"a\":2}");
        final var error = last(stream(JSONOptions.defaults(), path, 10));
        assertEquals(Kind.CORRUPT, error.kind());
        assertTrue(error.message().contains("line 2"), error.message());
    }

    // streaming: truncated JSON array fails loud

    @Test
    void testPermissiveModeSkipsBadNonObjectLines() throws IOException {
        final var path = write("p.jsonl", "{\"a\":1}\nnotjson\n5\n{\"a\":2}");
        final var options = JSONOptions.builder().lines(true).strict(false).build();
        assertEquals(List.of(1L, 2L), values(rows(batches(options, path, 10)), "a"));
    }

    @Test
    void testFlattensNestedObjects() throws IOException {
        final var path = write("nest.jsonl", "{\"id\":1,\"u\":{\"name\":\"a\"}}\n{\"id\":2,\"u\":{\"name\":\"b\"}}");
        // Flattening is opt-in.
        final var table = batches(JSONOptions.builder().flatten(true).build(), path, 10).getFirst();
        assertEquals(List.of("a", "b"), column(table, "u.name"));
    }

    @Test
    void testMatchesWholeFileReadJsonLinesOnValues() throws IOException {
        final var lines = IntStream.range(0, 120).mapToObj(i -> "{\"id\":" + i + ",\"v\":\"x" + i + "\"}")
                .collect(Collectors.joining("\n"));
        final var path = write("m.jsonl", lines);
        final var whole = attempt(JSONOptions.ndjson(), path).value();
        final var streamed = new ArrayList<Object>();
        for (final var table : batches(path, 40)) {
            streamed.addAll(column(table, "v"));
        }
        assertEquals(column(whole, "v"), streamed);
    }

    @Test
    void testReadBatchesStreamsAPlainJSONArray() throws IOException {
        final var path = write("arr.json", "[{\"a\":1},{\"a\":2},{\"a\":3}]");
        assertEquals(List.of(1L, 2L, 3L), values(rows(batches(JSONOptions.defaults(), path, SIZE)), "a"));
    }

    // streaming: late-appearing fields (no silent loss)

    private void assertTruncated(final String content) throws IOException {
        final var path = write("trunc.json", content);
        assertEquals(Kind.CORRUPT, last(stream(JSONOptions.defaults(), path, SIZE)).kind());
    }

    @Test
    void testMissingClosingBracketAfterOneElement() throws IOException {
        assertTruncated("[{\"id\":1}");
    }

    @Test
    void testMissingClosingBracketMidArray() throws IOException {
        assertTruncated("[{\"id\":1},{\"id\":2}");
    }

    @Test
    void testAWellFormedArrayAndEmptyStillSucceed() throws IOException {
        final var good = write("ok.json", "[{\"a\":1},{\"a\":2}]");
        assertEquals(List.of(1L, 2L), values(rows(batches(JSONOptions.defaults(), good, SIZE)), "a"));
        final var empty = write("empty.json", "[]");
        assertTrue(batches(JSONOptions.defaults(), empty, SIZE).isEmpty());
    }

    @Test
    void testUnboundedReadFileCapsNullInfersAFieldBeyondTheSample() throws IOException {
        final var path = write("late.jsonl", LATE);
        final var table = attempt(SAMPLED, path, unbounded()).value();
        assertTrue(table.schema().field("extra").isPresent());
        assertEquals("late", column(table, "extra").get(3));
    }

    // schema pin

    @Test
    void testBoundedDefaultReadFileFailsClosedOnALateField() throws IOException {
        final var path = write("late.jsonl", LATE);
        assertEquals(Kind.CORRUPT, attempt(SAMPLED, path).error().kind());
    }

    @Test
    void testStreamingReadBatchesFailsClosedOnALateField() throws IOException {
        final var path = write("late.jsonl", LATE);
        assertEquals(Kind.CORRUPT, last(stream(SAMPLED, path, 2)).kind());
    }

    @Test
    void testALateNewFieldFailsClosedWithoutAnExplicitSchema() throws IOException {
        final var path = write("a.jsonl", "{\"a\":1}\n{\"a\":2}\n{\"a\":3,\"b\":9}");
        assertEquals(Kind.CORRUPT, last(stream(PINNED, path, 1)).kind());
    }

    // line cap

    @Test
    void testAnExplicitSchemaPinsUpFrontALateNewFieldIsDropped() throws IOException {
        final var path = write("a.jsonl", "{\"a\":1}\n{\"a\":2}\n{\"a\":3,\"b\":9}");
        final var schema = new Schema(List.of(Field.of("a", DataType.INT64, true)));
        final var all = rows(batches(PINNED, path, 1, schema));
        assertEquals(List.of(1L, 2L, 3L), values(all, "a"));
        // 'b' is dropped (not in the pinned schema), so no field surprise.
        assertTrue(all.stream().noneMatch(row -> row.containsKey("b")));
    }

    @Test
    void testANormalJsonlStreamsInBoundedBatches() throws IOException {
        final var path = write("ok.jsonl", IntStream.range(0, 50)
                .mapToObj(i -> "{\"id\":" + i + ",\"v\":" + i * 2 + "}").collect(Collectors.joining("\n")));
        final var rows = rows(batches(JSONOptions.ndjson(), path, 7));
        assertEquals(50, rows.size());
        assertEquals(0L, rows.getFirst().get("id"));
        assertEquals(98L, rows.getLast().get("v"));
    }

    @Test
    void testASingleOverCapLineThrowsFormatExceptionNoOOM() throws IOException {
        final var huge = "{\"a\":\"" + "x".repeat(200000) + "\"}";
        final var path = write("big.jsonl", huge);
        final var options = JSONOptions.builder().lines(true).maxRecordBytes(1024).build();
        assertEquals(Kind.CORRUPT, last(stream(options, path, SIZE)).kind());
    }

    @Test
    void testRNLineEndingsParse() throws IOException {
        final var path = write("crlf.jsonl", "{\"id\":1}\r\n{\"id\":2}\r\n");
        assertEquals(List.of(1L, 2L), values(rows(batches(JSONOptions.ndjson(), path, SIZE)), "id"));
    }

    // JSON array grammar

    @Test
    void testTheDefault16MBCapAdmitsOrdinaryRows() throws IOException {
        final var path = write("def.jsonl", "{\"id\":1}\n{\"id\":2}\n{\"id\":3}");
        assertEquals(3, rows(batches(JSONOptions.ndjson(), path, SIZE)).size());
    }

    /**
     * {@code DataFrameIO.readJson(location)} of a file holding {@code content}.
     */
    private Result<Table, ErrorDetails> read(final String content) throws IOException {
        return attempt(JSONOptions.defaults(), write("x.json", content));
    }

    @Test
    void testMalformedArraysAreRejected() throws IOException {
        // Empty or whitespace-only input is no records, so it is no error.
        for (final var bad : List.of("[{},]", "[,{}]", "[{}] junk")) {
            final var result = read(bad);
            assertFalse(result.ok(), "should reject: \"" + bad + "\"");
            assertEquals(Kind.CORRUPT, result.error().kind(), "should reject: \"" + bad + "\"");
        }
    }
    // The scanner's own messages, escapes and record cap, and the row cap of a bounded read

    @Test
    void testValidJSONStillReads() throws IOException {
        assertNotNull(read("[{\"a\":1},{\"a\":2}]").value());
    }

    @Test
    void testTheArrayScannerNamesWhatIsWrong() {
        final Map<String, String> cases = Map.of(
                "[,{\"a\":1}]", "Unexpected comma in JSON array",
                "[{\"a\":1},,{\"a\":2}]", "Unexpected comma in JSON array",
                "[{\"a\":1}}]", "Unexpected \"}\" in JSON array",
                "[{\"a\":1},]", "Trailing comma in JSON array",
                "[{\"a\":1}] x", "Unexpected content after JSON array",
                "3", "Expected a top-level JSON array");
        cases.forEach((text, message) -> {
            final var error = streamed(text, JSONOptions.defaults()).error();
            assertEquals(Kind.CORRUPT, error.kind(), text);
            assertEquals(message, error.message(), text);
        });
    }

    @Test
    void testAnEscapedQuoteInsideAStringDoesNotEndIt() {
        final var table = streamed("[{\"a\":\"x\\\"]}\"},{\"a\":\"y\"}]", JSONOptions.defaults()).value();
        assertEquals(List.of("x\"]}", "y"), List.of(table.row(0).get("a"), table.row(1).get("a")));
    }

    @Test
    void testAnArrayElementPastTheRecordCapIsCorrupt() {
        final var error = streamed("[{\"a\":\"" + "x".repeat(200) + "\"}]",
                JSONOptions.builder().maxRecordBytes(100).build()).error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertEquals("JSON array element exceeds maxRecordBytes (100)", error.message());
    }

    @Test
    void testABoundedReadStopsAtMaxRows() {
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://n/a.json").value();
        assertTrue(storage.publish(location, "[{\"a\":1},{\"a\":2},{\"a\":3}]".getBytes(StandardCharsets.UTF_8))
                .ok());
        final var error = new JSONReader(JSONOptions.defaults()).read(storage, location,
                ScanOptions.builder().maxRows(2L).build()).error();
        assertEquals(Kind.LIMIT, error.kind());
        assertTrue(error.message().startsWith("JSON exceeds maxRows=2"), error.message());
    }
}
