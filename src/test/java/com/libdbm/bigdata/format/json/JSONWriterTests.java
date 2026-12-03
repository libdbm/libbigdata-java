package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link JSONWriter}: the decimal encoding, JSON values and shapes, bounded and streaming exports, crash-safe
 * writes, writes through Storage, writer failures reported as an Err, and the fidelity of each written type. Written
 * text is read back with {@link JSONReader}.
 */
class JSONWriterTests {

    @RegisterExtension
    final Stores stores = new Stores();
    private final LocalStorage local = new LocalStorage();
    @TempDir
    Path directory;

    private static Table rows(final List<Map<String, Object>> rows) {
        return Table.rows("t", rows).value();
    }

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private static List<Object> column(final Table table, final String name) {
        final var values = new ArrayList<Object>();
        for (var i = 0; i < table.size(); i++) {
            values.add(table.row(i).get(name));
        }
        return values;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> parse(final String text) {
        return (List<Map<String, Object>>) JSON.parse(text).value();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> object(final String text) {
        return (Map<String, Object>) JSON.parse(text).value();
    }

    private static Table frame(final int count) {
        final var many = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            many.add(row("id", (long) i, "name", "row-" + i));
        }
        return rows(many);
    }

    private static Table ints(final List<Long> ids) {
        final var id = Field.of("id", DataType.INT64, false);
        return Table.of("t", List.of(Columns.of(id, ids).value()), new Schema(List.of(id))).value();
    }

    /**
     * A value JSON cannot encode, so the write fails mid-way.
     */
    private static Table unencodable() {
        final var x = Field.of("x", DataType.STRING, false);
        return Table.of("t", List.of(ListColumn.of("x", DataType.STRING, List.of(new Object()), false).value()),
                new Schema(List.of(x))).value();
    }

    // JSON Writing Tests

    private static Table range(final int start, final int count) {
        final var id = Field.of("id", DataType.INT64, false);
        final var name = Field.of("name", DataType.STRING, false);
        final var ids = new ArrayList<Long>();
        final var names = new ArrayList<String>();
        for (var i = start; i < start + count; i++) {
            ids.add((long) i);
            names.add("n" + i);
        }
        return Table.of("t", List.of(Columns.of(id, ids).value(), Columns.of(name, names).value()),
                new Schema(List.of(id, name))).value();
    }

    private static Table small() {
        final var first = new LinkedHashMap<String, Object>();
        first.put("a", 1L);
        first.put("b", null);
        final var second = new LinkedHashMap<String, Object>();
        second.put("a", 2L);
        second.put("b", "x");
        return Table.rows("t", List.of(first, second)).value();
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private void write(final JSONOptions options, final Table table, final String name) {
        assertTrue(new JSONWriter(options).write(local, at(name), table).ok());
    }

    private Table back(final String name, final ScanOptions options) {
        return new JSONReader(JSONOptions.defaults()).read(local, at(name), options).value();
    }

    private List<Path> temps() throws IOException {
        try (var files = Files.list(directory)) {
            return files.filter(path -> path.toString().contains(".tmp")).toList();
        }
    }

    @Test
    void testWritesBasicJSONArrayFile() throws IOException {
        write(JSONOptions.defaults(), rows(List.of(row("id", 1L, "name", "Alice", "age", 30L),
                row("id", 2L, "name", "Bob", "age", 25L), row("id", 3L, "name", "Charlie", "age", 35L))),
                "output.json");
        final var parsed = parse(Files.readString(directory.resolve("output.json")));
        assertEquals(3, parsed.size());
        assertEquals("Alice", parsed.getFirst().get("name"));
        assertEquals(25L, parsed.get(1).get("age"));
        assertEquals(3L, parsed.get(2).get("id"));
    }

    // decimal JSON encoding is an exact string (pinned tradeoff)

    @Test
    void testWritesJSONLinesFormat() throws IOException {
        write(JSONOptions.ndjson(), rows(List.of(row("id", 1L, "product", "Widget A", "price", 10.99),
                row("id", 2L, "product", "Widget B", "price", 25.50))), "output.jsonl");
        final var lines = Files.readAllLines(directory.resolve("output.jsonl"));
        assertEquals(2, lines.size());
        assertEquals("Widget A", object(lines.getFirst()).get("product"));
        assertEquals(25.50, object(lines.get(1)).get("price"));
    }

    @Test
    void testWritesWithPrettyPrinting() throws IOException {
        write(JSONOptions.indented(), rows(List.of(row("id", 1L, "name", "Alice"), row("id", 2L, "name", "Bob"))),
                "pretty.json");
        final var content = Files.readString(directory.resolve("pretty.json"));
        assertTrue(content.contains("[\n"));
        assertTrue(content.contains("  {"));
        assertTrue(content.contains("    \"id\""));
        assertTrue(content.contains("    \"name\""));
    }

    // JSON values and shapes (the writes)

    @Test
    void testHandlesNullValuesInOutput() throws IOException {
        write(JSONOptions.defaults(), rows(List.of(row("id", 1L, "name", "Alice", "value", 100L),
                row("id", 2L, "name", null, "value", 200L), row("id", 3L, "name", "Charlie", "value", null))),
                "nulls.json");
        final var parsed = parse(Files.readString(directory.resolve("nulls.json")));
        assertNull(parsed.get(1).get("name"));
        assertNull(parsed.get(2).get("value"));
    }

    @Test
    void testPreservesComplexDataTypes() throws IOException {
        write(JSONOptions.defaults(), rows(List.of(
                row("id", 1L, "nested", row("key", "value", "num", 42L), "array", List.of(1L, 2L, 3L), "bool", true),
                row("id", 2L, "nested", row("key", "other", "num", 99L), "array", List.of(4L, 5L, 6L), "bool",
                        false))),
                "complex.json");
        final var parsed = parse(Files.readString(directory.resolve("complex.json")));
        @SuppressWarnings("unchecked")
        final var nested = (Map<String, Object>) parsed.getFirst().get("nested");
        assertEquals("value", nested.get("key"));
        assertEquals(List.of(1L, 2L, 3L), parsed.getFirst().get("array"));
        assertEquals(false, parsed.get(1).get("bool"));
    }

    // #6 JSON bounded / streaming export

    @Test
    void testAutoDetectsFormatFromExtension() throws IOException {
        final var table = rows(List.of(row("id", 1L, "value", "A"), row("id", 2L, "value", "B")));
        // .json should write as array
        write(JSONOptions.defaults(), table, "data.json");
        final var content = Files.readString(directory.resolve("data.json"));
        assertTrue(content.startsWith("["));
        assertTrue(content.endsWith("]"));
        // .jsonl should write as lines
        write(JSONOptions.defaults(), table, "data.jsonl");
        final var lines = Files.readAllLines(directory.resolve("data.jsonl"));
        assertEquals(2, lines.size());
        assertTrue(lines.getFirst().startsWith("{"));
    }

    @Test
    void testRoundTripPreservesDataIntegrity() {
        final var original = List.of(row("id", 1L, "name", "Alice", "score", 95.5, "active", true),
                row("id", 2L, "name", "Bob", "score", 87.3, "active", false),
                row("id", 3L, "name", "Charlie", "score", 92.0, "active", true));
        write(JSONOptions.defaults(), rows(original), "roundtrip.json");
        final var table = back("roundtrip.json", ScanOptions.defaults());
        assertEquals(3, table.size());
        for (var i = 0; i < original.size(); i++) {
            assertEquals(original.get(i), table.row(i));
        }
    }

    @Test
    void testADecimalValueIsWrittenAsAnExactNumber() {
        // A JSON number holds any precision (RFC 8259), so a decimal is one.
        final var price = Field.of("price", DataType.DECIMAL, false).withDecimal(10, 2);
        // 1.50 at scale 2
        final var table = Table.of("t", List.of(Columns.of(price, List.of(BigInteger.valueOf(150))).value()),
                new Schema(List.of(price))).value();
        final var json = new JSONWriter(JSONOptions.defaults()).text(table).value();
        // The exact digits at the column's scale, never rounded through a double.
        assertTrue(json.contains("\"price\":1.50"), json);
    }

    // crash-safe writers

    // An integer past the range of a long is a JSON number, as the reader reads it exactly.
    @Test
    void testALargeIntegerIsWrittenAsANumber() {
        final var big = new BigInteger("123456789012345678901234567890");
        final var negative = Field.of("n", DataType.DECIMAL, false).withDecimal(10, 3);
        final var table = Table.of("t", List.of(Columns.of(negative, List.of(BigInteger.valueOf(-5))).value()),
                new Schema(List.of(negative))).value();
        assertTrue(new JSONWriter(JSONOptions.defaults()).text(table).value().contains("\"n\":-0.005"));
        final var nested = Table.rows("t", List.of(Map.of("l", List.of(big)))).value();
        assertTrue(new JSONWriter(JSONOptions.defaults()).text(nested).value().contains("[" + big + "]"));
    }

    @Test
    void testNaNAndInfinitiesWriteAsNull() {
        final var table = rows(List.of(row("x", 1.5), row("x", Double.NaN), row("x", Double.POSITIVE_INFINITY)));
        assertTrue(new JSONWriter(JSONOptions.defaults()).text(table).value().contains("null"));
        write(JSONOptions.defaults(), table, "x.json");
        assertEquals(Arrays.asList(1.5, null, null), column(back("x.json", ScanOptions.defaults()), "x"));
    }

    @Test
    void testAJSONLDestinationIsWrittenAsJSONLines() throws IOException {
        write(JSONOptions.defaults(), rows(List.of(row("a", 1L), row("a", 2L))), "t.jsonl");
        assertEquals("{\"a\":1}\n{\"a\":2}", Files.readString(directory.resolve("t.jsonl")));
        assertEquals(2, back("t.jsonl", ScanOptions.defaults()).size());
    }

    @Test
    void testJSONLinesExportStreamsAndRoundTrips() throws IOException {
        write(JSONOptions.ndjson(), frame(5000), "out.jsonl");
        assertEquals(5000, Files.readAllLines(directory.resolve("out.jsonl")).size());
    }

    // JSON through Storage (the writes), each against every store Stores gives

    @Test
    void testCompactJSONArrayExportStreamsAValidArray() {
        write(JSONOptions.defaults(), frame(2000), "out.json");
        assertEquals(2000, back("out.json", ScanOptions.builder().maxRows(null).build()).size());
    }

    @Test
    void testAFailedJSONWritePreservesThePreviousFileAndLeavesNoTemp() throws IOException {
        write(JSONOptions.defaults(), ints(List.of(1L, 2L, 3L)), "out.json");
        final var good = Files.readString(directory.resolve("out.json"));
        final var failed = new JSONWriter(JSONOptions.defaults()).write(local, at("out.json"), unencodable());
        assertEquals(Kind.INVALID, failed.error().kind());
        assertEquals(good, Files.readString(directory.resolve("out.json")));
        assertEquals(List.of(), temps());
    }

    @Test
    void testSuccessfulCSVJSONWritesReplaceAtomicallyWithNoTempOrphan() throws IOException {
        final var csv = new CSVWriter(CSVOptions.defaults());
        assertTrue(csv.write(local, at("out.csv"), ints(List.of(1L, 2L))).ok());
        write(JSONOptions.defaults(), ints(List.of(1L, 2L)), "out.json");
        assertTrue(csv.write(local, at("out.csv"), ints(List.of(9L))).ok());
        write(JSONOptions.defaults(), ints(List.of(9L)), "out.json");
        assertTrue(Files.readString(directory.resolve("out.csv")).contains("9"));
        assertFalse(Files.readString(directory.resolve("out.csv")).contains("1"));
        assertTrue(Files.readString(directory.resolve("out.json")).contains("9"));
        assertEquals(List.of(), temps());
    }

    private Store store(final String name) {
        return new Store(name, stores.storage(name), stores.root(name));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testRoundTripsEagerlyUnboundedAndInBatches(final String kind) {
        final var store = store(kind);
        for (final var name : List.of("t.json", "t.jsonl")) {
            final var location = store.at("j/" + name);
            assertTrue(new JSONWriter(JSONOptions.defaults()).write(store.storage(), location,
                    Stream.of(Result.ok(range(0, 600)), Result.ok(range(600, 400)))).ok(), name);
            final var reader = new JSONReader(JSONOptions.defaults());
            final var table = reader.read(store.storage(), location, ScanOptions.defaults()).value();
            assertEquals(999L, column(table, "id").getLast(), name);
            final var whole = reader.read(store.storage(), location,
                    ScanOptions.builder().maxRows(null).maxBytes(null).build()).value();
            assertEquals(1000, whole.size(), name);
            final var options = name.endsWith(".jsonl") ? JSONOptions.ndjson() : JSONOptions.defaults();
            try (var batches = new JSONReader(options).batches(store.storage(), location, 250,
                    ScanOptions.defaults(), null)) {
                assertEquals(1000, batches.mapToInt(batch -> batch.value().size()).sum(), name);
            }
        }
    }

    /**
     * An indented array is written a row at a time, byte for byte the whole table's text.
     */
    @Test
    void testAnIndentedArrayStreamsAsTheWholeTablesText() {
        final var writer = new JSONWriter(JSONOptions.indented());
        final var sink = new ByteArrayOutputStream();
        assertTrue(writer.write(sink, Stream.of(Result.ok(range(0, 600)), Result.ok(range(600, 0)),
                Result.ok(range(600, 400)))).ok());
        assertEquals(writer.text(range(0, 1000)).value(), sink.toString(StandardCharsets.UTF_8));
        final var empty = new ByteArrayOutputStream();
        assertTrue(writer.write(empty, Stream.empty()).ok());
        assertEquals("[]", empty.toString(StandardCharsets.UTF_8));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAPrettyPrintedArrayRoundTrips(final String kind) {
        final var store = store(kind);
        final var options = JSONOptions.builder().pretty(true).build();
        assertTrue(new JSONWriter(options).write(store.storage(), store.at("p.json"),
                Stream.of(Result.ok(range(0, 3)))).ok());
        final var table = new JSONReader(JSONOptions.defaults()).read(store.storage(), store.at("p.json"),
                ScanOptions.defaults()).value();
        assertEquals(List.of("n0", "n1", "n2"), column(table, "name"));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAFailedWriteLeavesThePreviousObjectIntact(final String kind) throws IOException {
        final var store = store(kind);
        final var writer = new JSONWriter(JSONOptions.defaults());
        assertTrue(writer.write(store.storage(), store.at("t.jsonl"), Stream.of(Result.ok(range(0, 2)))).ok());
        // The source fails after its first batch, as an Err element.
        final Stream<Result<Table, ErrorDetails>> broken = Stream.of(Result.ok(range(2, 2)),
                Result.fail(Kind.IO, "source failed"));
        assertFalse(writer.write(store.storage(), store.at("t.jsonl"), broken).ok());
        final var table = new JSONReader(JSONOptions.defaults()).read(store.storage(), store.at("t.jsonl"),
                ScanOptions.defaults()).value();
        assertEquals(List.of(0L, 1L), column(table, "id"));
        if (store.name().equals("local")) {
            try (var files = Files.list(Path.of(store.root().path()))) {
                assertEquals(1, files.count());
            }
        }
    }

    // writer boundaries report failures as Err

    @Test
    void testAnUnwritableDestinationIsKindIOAndLeavesNoFile() throws IOException {
        // A directory where the file should go cannot be replaced by the write.
        Files.createDirectory(directory.resolve("out"));
        final var result = new JSONWriter(JSONOptions.defaults()).write(local, at("out"),
                rows(List.of(row("id", 1L))));
        assertEquals(Kind.IO, result.error().kind(), "JsonWriter");
        try (var files = Files.list(directory)) {
            assertEquals(List.of(), files.filter(path -> path.toString().endsWith(".tmp")).toList());
        }
    }

    // writer type fidelity

    @Test
    void testJSONWriterEmitsTheCASTTextOfATimestampAndDecimal() {
        final var ts = Field.of("ts", DataType.TIMESTAMP, false);
        final var decimal = Field.of("dec", DataType.DECIMAL, false).withDecimal(10, 2);
        final var table = Table.of("t", List.of(
                Columns.of(ts, List.of(Instant.parse("2021-03-15T10:30:15Z"))).value(),
                Columns.of(decimal, List.of(BigInteger.valueOf(12345))).value()), new Schema(List.of(ts, decimal)))
                .value();
        final var json = new JSONWriter(JSONOptions.ndjson()).text(table).value();
        // A decimal is an exact JSON number.
        assertTrue(json.contains("\"dec\":123.45"), json);
        assertTrue(json.contains("\"ts\":\"2021-03-15 10:30:15\""), json);
    }
    // Leaving nulls out, an indented array from batches, and the stream sink

    @Test
    void testNullFieldsAreLeftOutWhenNullsIsFalse() {
        assertEquals("[{\"a\":1},{\"a\":2,\"b\":\"x\"}]",
                new JSONWriter(JSONOptions.builder().nulls(false).build()).text(small()).value());
        assertEquals("[{\"a\":1,\"b\":null},{\"a\":2,\"b\":\"x\"}]",
                new JSONWriter(JSONOptions.defaults()).text(small()).value());
    }

    // A value inside a list or struct takes its top-level form, and with nulls left out a NaN is left out as a null
    // is.
    @Test
    void testNestedValuesTakeTheirTopLevelFormAndANaNIsLeftOutWithTheNulls() {
        final var days = Field.nested("days", DataType.LIST, List.of(Field.of("item", DataType.DATE)));
        final var point = Field.nested("p", DataType.STRUCT, List.of(Field.decimal("x", 10, 2),
                Field.of("t", DataType.TIME), Field.of("b", DataType.BINARY)));
        final var member = new LinkedHashMap<String, Object>();
        member.put("x", BigInteger.valueOf(150));
        member.put("t", Duration.ofMillis(3_723_400));
        member.put("b", new byte[]{1});
        final var values = new LinkedHashMap<String, Object>();
        values.put("days", List.of(Instant.parse("2024-01-02T00:00:00Z")));
        values.put("p", member);
        values.put("f", Double.NaN);
        final var table = Table.rows("t", List.of(values), new Schema(List.of(days, point,
                Field.of("f", DataType.FLOAT64)))).value();
        assertEquals("[{\"days\":[\"2024-01-02\"],\"p\":{\"x\":1.50,\"t\":\"01:02:03.4\",\"b\":\"\\\\x01\"}}]",
                new JSONWriter(JSONOptions.builder().nulls(false).build()).text(table).value());
    }

    @Test
    void testIndentedBatchesAreWrittenAsOneArray() throws IOException {
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://n/t.json").value();
        final var writer = new JSONWriter(JSONOptions.indented());
        assertTrue(writer.write(storage, location, Stream.of(Result.ok(small()), Result.ok(small()))).ok());
        try (var input = storage.open(location).value()) {
            final var text = new String(input.read(0, (int) input.length()).value(), StandardCharsets.UTF_8);
            assertTrue(text.startsWith("[\n  {\n    \"a\": 1,"), text);
            assertEquals(4, new JSONReader(JSONOptions.defaults()).read(text, ScanOptions.defaults()).value().size());
        }
    }

    @Test
    void testTheStreamSinkFollowsTheLinesOption() {
        final var lines = new ByteArrayOutputStream();
        assertTrue(new JSONWriter(JSONOptions.ndjson()).write(lines, Stream.of(Result.ok(small()))).ok());
        assertEquals("{\"a\":1,\"b\":null}\n{\"a\":2,\"b\":\"x\"}", lines.toString(StandardCharsets.UTF_8));
        final var array = new ByteArrayOutputStream();
        assertTrue(new JSONWriter(JSONOptions.defaults()).write(array, Stream.of(Result.ok(small()))).ok());
        assertEquals("[{\"a\":1,\"b\":null},{\"a\":2,\"b\":\"x\"}]", array.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testAnUnknownEncodingFailsTheWriteAndLeavesNoFile() throws IOException {
        final var table = rows(List.of(row("a", 1L)));
        // An unknown encoding name, though the JDK knows utf-16.
        final var writer = new JSONWriter(JSONOptions.builder().encoding("utf-16").build());
        for (final var name : List.of("a.json", "a.jsonl")) {
            assertFalse(writer.write(local, at(name), table).ok(), name);
        }
        try (var files = Files.list(directory)) {
            assertEquals(List.of(), files.toList());
        }
    }

    // streaming

    private record Store(String name, Storage storage, Location root) {

        Location at(final String child) {
            return root.child(child).value();
        }
    }
}
