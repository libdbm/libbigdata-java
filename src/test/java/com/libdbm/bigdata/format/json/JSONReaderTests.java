package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the JSON reader on text: inference, flattening, caps, projection, depth and malformed input. A
 * {@code .jsonl} file reads with {@link JSONOptions#ndjson}.
 */
class JSONReaderTests {

    /**
     * Flattening, which the flatten tests ask for: it is off by default.
     */
    private static final JSONOptions FLAT = JSONOptions.builder().flatten(true).build();
    private static final String MIXED = "[{\"a\":1},\"not an object\",{\"a\":3}]";
    private static final JSONOptions EXPAND = JSONOptions.builder().expand(true).build();
    private static final String EXPANDED = "[{\"id\":0,\"v\":[0,1,2,3,4,5,6,7,8,9]},"
            + "{\"id\":1,\"v\":[10,11,12,13,14,15,16,17,18,19]}]";
    private static final LocalStorage DISK = new LocalStorage();

    private static Result<Table, ErrorDetails> attempt(final JSONOptions options, final String text,
            final ScanOptions scan) {
        return new JSONReader(options).read(text, scan);
    }

    private static Result<Table, ErrorDetails> attempt(final JSONOptions options, final String text) {
        return attempt(options, text, ScanOptions.defaults());
    }

    private static Result<Table, ErrorDetails> attempt(final String text) {
        return attempt(JSONOptions.defaults(), text);
    }

    private static Table read(final JSONOptions options, final String text) {
        return attempt(options, text).value();
    }

    private static Table read(final String text) {
        return read(JSONOptions.defaults(), text);
    }

    // JSON values and shapes

    private static List<Object> column(final Table table, final String name) {
        final var column = table.column(name).value().orElseThrow();
        final var values = new ArrayList<Object>();
        for (var i = 0; i < table.size(); i++) {
            values.add(column.value(i));
        }
        return values;
    }

    private static List<Object> values(final Table table, final String name) {
        final var values = new ArrayList<Object>();
        for (var i = 0; i < table.size(); i++) {
            values.add(table.row(i).get(name));
        }
        return values;
    }

    private static DataType type(final Table table, final String name) {
        return table.schema().field(name).orElseThrow().type();
    }

    // cross-record type conflict (inferred schema is not strict)

    private static ScanOptions rows(final Long max) {
        return ScanOptions.builder().maxRows(max).build();
    }

    private static String fixture(final String name) throws URISyntaxException {
        return Path.of(Objects.requireNonNull(JSONReaderTests.class.getResource(name)).toURI()).toString();
    }

    private static List<List<Object>> values(final SQLEngine engine, final String sql) {
        return engine.execute(sql).value().rows().stream().map(row -> List.copyOf(row.values())).toList();
    }

    private static List<DataType> types(final Table table) {
        return table.schema().fields().stream().map(Field::type).toList();
    }

    // JSON Reading Tests

    /**
     * The table at {@code location} by every read: capped and streamed, whole, and through a lazy frame.
     */
    private static List<Table> reads(final Location location) {
        final var reader = new JSONReader(JSONOptions.defaults());
        final var storage = new LocalStorage();
        return List.of(reader.read(storage, location, ScanOptions.defaults()).value(),
                reader.read(storage, location, ScanOptions.builder().maxRows(null).maxBytes(null).build()).value(),
                DataFrame.read(storage, location, JSONOptions.defaults(), ScanOptions.defaults()).value().execute()
                        .value());
    }

    private static Location file(final Path directory, final String name, final String text) throws IOException {
        final var path = directory.resolve(name);
        Files.writeString(path, text, StandardCharsets.UTF_8);
        return Location.file(path.toString());
    }

    // flatten name collisions

    private static List<Result<Table, ErrorDetails>> drain(final JSONReader reader, final Location location) {
        try (var batches = reader.batches(DISK, location, 1000, ScanOptions.defaults(), null)) {
            return batches.toList();
        }
    }

    @Test
    void testIntegersBeyondInt64ReadExactly() {
        final var array = "[{\"id\":12345678901234567890},{\"id\":1}]";
        final var lines = "{\"id\":12345678901234567890}\n{\"id\":1}\n";
        final var stream = new ByteArrayInputStream(lines.getBytes(StandardCharsets.UTF_8));
        final var tables = List.of(read(array), read(JSONOptions.ndjson(), lines),
                new JSONReader(JSONOptions.ndjson()).read(stream, ScanOptions.defaults()).value());
        for (final var table : tables) {
            assertEquals(DataType.DECIMAL, type(table, "id"));
            final var text = new ArrayList<String>();
            for (final var row : table.rows()) {
                text.add(String.valueOf(row.get("id")));
            }
            assertEquals(List.of("12345678901234567890", "1"), text);
        }
    }

    @Test
    void testASingleTopLevelObjectReadsThroughEveryPath() {
        final var object = "{\"a\":1,\"b\":\"x\"}";
        final var stream = new ByteArrayInputStream(object.getBytes(StandardCharsets.UTF_8));
        for (final var table : List.of(read(object), attempt(JSONOptions.defaults(), object, rows(null)).value(),
                new JSONReader(JSONOptions.defaults()).read(stream, ScanOptions.defaults()).value())) {
            assertEquals(List.of(Map.of("a", 1L, "b", "x")), table.rows());
        }
    }

    @Test
    void testAStrayClosingBraceIsNotTheEndOfTheArray() {
        assertEquals(Kind.CORRUPT, attempt("[{\"a\":1}}").error().kind());
    }

    @Test
    void testAFieldMixingIntAndStringResolvesToStringValuesCoerced() {
        final var table = read("[{\"x\": 1}, {\"x\": \"a\"}]");
        assertEquals(DataType.STRING, type(table, "x"));
        assertEquals(List.of("1", "a"), values(table, "x"));
        assertTrue(values(table, "x").stream().allMatch(String.class::isInstance));
    }

    @Test
    void testBoolThenIntReversedKeyOrderAlsoCoercesToString() {
        final var table = read("[{\"y\": true}, {\"y\": 2}]");
        assertEquals(DataType.STRING, type(table, "y"));
        assertEquals(List.of("true", "2"), values(table, "y"));
    }

    @Test
    void testInferTypesFalseRendersEveryScalarAsItsStringForm() {
        final var table = read(JSONOptions.builder().infer(false).build(), "[{\"x\": 1}, {\"x\": true}]");
        assertEquals(List.of("1", "true"), values(table, "x"));
    }

    @Test
    void testJSONLinesWithACrossRecordConflictCoercesDoesNotThrow() {
        final var table = read(JSONOptions.ndjson(), "{\"x\": 1}\n{\"x\": \"a\"}");
        assertEquals(DataType.STRING, type(table, "x"));
        assertEquals(List.of("1", "a"), values(table, "x"));
    }

    @Test
    void testReadsBasicJSONArrayFile() {
        final var table = read("""
                [
                          {"id": 1, "name": "Alice", "age": 30},
                          {"id": 2, "name": "Bob", "age": 25},
                          {"id": 3, "name": "Charlie", "age": 35}
                        ]""");
        assertEquals(3, table.size());
        assertEquals(3, table.width());
        assertEquals(List.of("id", "name", "age"), table.schema().names());
        assertEquals(Map.of("id", 1L, "name", "Alice", "age", 30L), table.row(0));
        assertEquals(Map.of("id", 2L, "name", "Bob", "age", 25L), table.row(1));
        assertEquals(Map.of("id", 3L, "name", "Charlie", "age", 35L), table.row(2));
    }

    @Test
    void testReadsJSONLinesFormat() {
        final var table = read(JSONOptions.ndjson(), """
                {"id": 1, "product": "Widget A", "price": 10.99}
                {"id": 2, "product": "Widget B", "price": 25.50}
                {"id": 3, "product": "Widget C", "price": 15.00}""");
        assertEquals(3, table.size());
        assertEquals("Widget A", table.row(0).get("product"));
        assertEquals(25.50, table.row(1).get("price"));
        assertEquals(3L, table.row(2).get("id"));
    }

    @Test
    void testALiteralDottedKeyCollidingWithANestedPathThrows() {
        assertEquals(Kind.CORRUPT, attempt(FLAT, "[{\"a.b\": 1, \"a\": {\"b\": 2}}]").error().kind());
    }

    @Test
    void testTheReverseKeyOrderThrowsTooNotOrderDependent() {
        assertEquals(Kind.CORRUPT, attempt(FLAT, "[{\"a\": {\"b\": 2}, \"a.b\": 1}]").error().kind());
    }

    @Test
    void testTheErrorNamesTheCollidingField() {
        final var error = attempt(FLAT, "[{\"a.b\": 1, \"a\": {\"b\": 2}}]").error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertTrue(error.message().contains("a.b"), error.message());
    }

    // array element typing

    @Test
    void testTwoNestedPathsCollidingOnOneNameThrow() {
        assertEquals(Kind.CORRUPT, attempt(FLAT, "[{\"a\": {\"b\": {\"c\": 1}}, \"a.b\": {\"c\": 2}}]").error().kind());
    }

    @Test
    void testFlattenNestedFalseKeepsBothFieldsIntact() {
        final var table = read(JSONOptions.builder().flatten(false).build(), "[{\"a.b\": 1, \"a\": {\"b\": 2}}]");
        assertEquals(1, table.size());
        final var row = table.row(0);
        assertEquals(1L, row.get("a.b"));
        assertEquals(Map.of("b", 2L), row.get("a"));
    }

    @Test
    void testDistinctFlattenedNamesAreUnaffected() {
        final var table = read(FLAT, "[{\"a\": {\"b\": 1, \"c\": 2}, \"d\": 3}]");
        assertEquals(1, table.size());
        final var row = table.row(0);
        assertEquals(1L, row.get("a.b"));
        assertEquals(2L, row.get("a.c"));
        assertEquals(3L, row.get("d"));
    }

    @Test
    void testHandlesNestedJSONObjectsWithFlattening() {
        // Flattening is opt-in: nested objects become a column per path.
        final var table = read(FLAT, """
                [
                          {
                            "id": 1,
                            "user": {
                              "name": "Alice",
                              "email": "alice@example.com"
                            },
                            "scores": [90, 85, 92]
                          },
                          {
                            "id": 2,
                            "user": {
                              "name": "Bob",
                              "email": "bob@example.com"
                            },
                            "scores": [78, 82, 88]
                          }
                        ]""");
        assertEquals(2, table.size());
        assertEquals("Alice", table.row(0).get("user.name"));
        assertEquals("alice@example.com", table.row(0).get("user.email"));
        assertEquals("Bob", table.row(1).get("user.name"));
        assertInstanceOf(List.class, table.row(0).get("scores"));
        assertEquals(List.of(90L, 85L, 92L), table.row(0).get("scores"));
    }

    @Test
    void testPreservesNestedJSONObjectsWithoutFlattening() {
        final var table = read(JSONOptions.builder().flatten(false).build(), """
                [
                          {
                            "id": 1,
                            "user": {
                              "name": "Alice",
                              "email": "alice@example.com"
                            },
                            "metadata": {"level": 5}
                          }
                        ]""");
        final var row = table.row(0);
        final var user = assertInstanceOf(Map.class, row.get("user"));
        assertEquals("Alice", user.get("name"));
        final var metadata = assertInstanceOf(Map.class, row.get("metadata"));
        assertEquals(5L, metadata.get("level"));
    }

    // expandArrays cap: 2 records x a 10-element array = 20 rows out of 2 records in

    @Test
    void testHandlesNullValuesCorrectly() {
        final var table = read("""
                [
                          {"id": 1, "name": "Alice", "value": 100},
                          {"id": 2, "name": null, "value": 200},
                          {"id": 3, "name": "Charlie", "value": null},
                          {"id": 4, "name": "David"}
                        ]""");
        assertNull(table.row(1).get("name"));
        assertNull(table.row(2).get("value"));
        assertTrue(table.row(3).containsKey("value"));
        assertNull(table.row(3).get("value"));
    }

    @Test
    void testPreservesDataTypesFromJSON() {
        final var table = read(JSONOptions.builder().flatten(false).build(), """
                [
                          {
                            "int": 42,
                            "float": 3.14,
                            "bool": true,
                            "string": "hello",
                            "null": null,
                            "array": [1, 2, 3],
                            "object": {"key": "value"}
                          },
                          {
                            "int": -100,
                            "float": 2.718,
                            "bool": false,
                            "string": "world",
                            "null": null,
                            "array": [4, 5, 6],
                            "object": {"key": "another"}
                          }
                        ]""");
        final var row = table.row(0);
        assertEquals(42L, row.get("int"));
        assertEquals(3.14, row.get("float"));
        assertEquals(true, row.get("bool"));
        assertEquals("hello", row.get("string"));
        assertNull(row.get("null"));
        assertEquals(List.of(1L, 2L, 3L), row.get("array"));
        final var object = assertInstanceOf(Map.class, row.get("object"));
        assertEquals("value", object.get("key"));
    }

    @Test
    void testHandlesEmptyJSONArray() {
        final var table = read("[]");
        assertEquals(0, table.size());
        assertTrue(table.isEmpty());
    }

    @Test
    void testHandlesSparseJSONData() {
        final var table = read(JSONOptions.ndjson(), """
                {"id": 1, "name": "Alice", "age": 30}
                {"id": 2, "name": "Bob"}
                {"id": 3, "age": 35}
                {"id": 4, "name": "David", "age": 28, "city": "NYC"}""");
        assertEquals(4, table.size());
        assertEquals(4, table.width());
        assertNull(table.row(1).get("age"));
        assertNull(table.row(2).get("name"));
        assertEquals("NYC", table.row(3).get("city"));
        assertNull(table.row(0).get("city"));
    }

    @Test
    void testHandlesLargeNumbersCorrectly() {
        final var table = read("""
                [
                          {
                            "small_int": 42,
                            "large_int": 9223372036854775807,
                            "small_float": 3.14,
                            "large_float": 1.7976931348623157e+308,
                            "negative": -9223372036854775808
                          }
                        ]""");
        final var row = table.row(0);
        assertEquals(42L, row.get("small_int"));
        assertEquals(9223372036854775807L, row.get("large_int"));
        assertEquals(3.14, row.get("small_float"));
        assertEquals(-9223372036854775808L, row.get("negative"));
    }

    @Test
    void testStrictReadStringNamesTheBadElement() {
        final var error = attempt(MIXED).error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertTrue(error.message().contains("element 1"), error.message());
        assertTrue(error.message().contains("object"), error.message());
    }

    // JSON Lines strict-by-default

    @Test
    void testPermissiveReadStringSkipsIt() {
        final var table = read(JSONOptions.builder().strict(false).build(), MIXED);
        assertEquals(2, table.size());
        assertEquals(List.of(1L, 3L), column(table, "a"));
    }

    @Test
    void testAnAllObjectArrayIsUnaffected() {
        assertEquals(List.of(1L, 2L), column(read("[{\"a\":1},{\"a\":2}]"), "a"));
    }

    @Test
    void testABareObjectIsStillAccepted() {
        assertEquals(List.of(1L), column(read("{\"a\":1}"), "a"));
    }

    @Test
    void testExpansionPastMaxRowsThrows() {
        assertEquals(Kind.LIMIT, attempt(EXPAND, EXPANDED, rows(5L)).error().kind());
    }
    // The caps, limit, projection and depth the reader takes from ScanOptions and JSONOptions

    @Test
    void testExpansionUpToMaxRowsIsAllowed() {
        assertEquals(20, attempt(EXPAND, EXPANDED, rows(20L)).value().size());
    }

    @Test
    void testMaxRowsNullOptsOut() {
        final var table = attempt(EXPAND, EXPANDED, rows(null)).value();
        assertEquals(20, table.size());
        assertEquals(0L, table.column("v").value().orElseThrow().value(0));
    }

    @Test
    void testThePreExpansionRecordCountIsStillCapped() {
        assertEquals(Kind.LIMIT, attempt(EXPAND, EXPANDED, rows(1L)).error().kind());
    }

    @Test
    void testStrictDefaultThrowsWithALineNumberOnMalformedInput() {
        final var error = attempt(JSONOptions.ndjson(), "{\"a\":1}\nnotjson\n{\"a\":2}").error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertTrue(error.message().contains("line 2"), error.message());
    }

    @Test
    void testStrictRejectsNonObjectLines() {
        assertEquals(Kind.CORRUPT, attempt(JSONOptions.ndjson(), "{\"a\":1}\n5\n{\"a\":2}").error().kind());
    }

    @Test
    void testPermissiveModeSkipsBadLinesAndKeepsTheRest() {
        final var options = JSONOptions.ndjson().toBuilder().strict(false).build();
        final var table = read(options, "{\"a\":1}\nnotjson\n{\"a\":2}\n5");
        assertEquals(List.of(1L, 2L), column(table, "a"));
    }

    @Test
    void testValidInputIsUnaffected() {
        assertEquals(3, read(JSONOptions.ndjson(), "{\"a\":1}\n{\"a\":2}\n{\"a\":3}").size());
    }

    @Test
    void testFlatteningStopsAtTheDepthAndKeepsDeeperObjectsWhole() {
        final var one = read(JSONOptions.builder().flatten(true).depth(1).build(), "[{\"a\":{\"b\":{\"c\":1}}}]");
        assertEquals(List.of("a"), one.schema().fields().stream().map(field -> field.name()).toList());
        assertEquals(Map.of("b", Map.of("c", 1L)), one.row(0).get("a"));
        final var table = read(JSONOptions.builder().flatten(true).depth(2).build(), "[{\"a\":{\"b\":{\"c\":1}}}]");
        assertEquals(List.of("a.b"), table.schema().fields().stream().map(field -> field.name()).toList());
        assertEquals(Map.of("c", 1L), table.row(0).get("a.b"));
        final var deep = read(FLAT, "[{\"a\":{\"b\":{\"c\":1}}}]");
        assertEquals(1L, deep.row(0).get("a.b.c"));
    }

    // sparse and widening JSON columns

    @Test
    void testMoreRecordsThanMaxRowsIsALimit() {
        final var error = new JSONReader(JSONOptions.defaults()).read("[{\"a\":1},{\"a\":2},{\"a\":3}]",
                ScanOptions.builder().maxRows(2L).build()).error();
        assertEquals(Kind.LIMIT, error.kind());
        assertTrue(error.message().startsWith("JSON exceeds maxRows=2"), error.message());
    }

    @Test
    void testAStreamPastMaxBytesIsALimitAsItAccumulates() {
        final var bytes = "[{\"a\":1},{\"a\":2}]".getBytes(StandardCharsets.UTF_8);
        final var error = new JSONReader(JSONOptions.defaults()).read(new ByteArrayInputStream(bytes),
                ScanOptions.builder().maxBytes(5L).build()).error();
        assertEquals(Kind.LIMIT, error.kind());
        assertTrue(error.message().startsWith("JSON stream exceeds maxBytes=5"), error.message());
    }

    @Test
    void testTheLimitKeepsTheFirstRows() {
        final var table = new JSONReader(JSONOptions.defaults()).read("[{\"a\":1},{\"a\":2},{\"a\":3}]",
                ScanOptions.builder().limit(2).build()).value();
        assertEquals(List.of(1L, 2L), column(table, "a"));
    }

    /**
     * A file read under caps, as the defaults have, is filtered before it is limited and projected.
     */
    @Test
    void testACappedFileReadAppliesItsFilter(@TempDir final Path dir) throws IOException {
        final var file = Files.writeString(dir.resolve("f.jsonl"), "{\"a\":1,\"b\":\"x\"}\n{\"a\":2,\"b\":\"y\"}\n"
                + "{\"a\":3,\"b\":\"z\"}\n");
        final var reader = new JSONReader(JSONOptions.defaults());
        final var location = Location.file(file.toString());
        final var table = reader.read(new LocalStorage(), location, ScanOptions.builder().projection(List.of("b"))
                .filter(RowFilter.compare("a", FilterOp.GE, 2L)).limit(1).build()).value();
        assertEquals(List.of("b"), table.schema().names());
        assertEquals(List.of("y"), column(table, "b"));
        failsWith(reader.read(new LocalStorage(), location, ScanOptions.builder()
                .filter(RowFilter.compare("zz", FilterOp.EQ, 1L)).build()), Kind.INVALID, "zz");
    }

    @Test
    void testTheRowsALimitKeepsHoldNothingOfTheRest() {
        // A slice is a view: the two rows kept are copied, so the 100 read are let go.
        final var json = new StringBuilder("[");
        for (var i = 0; i < 100; i++) {
            json.append(i == 0 ? "" : ",").append("{\"a\":").append(i).append(",\"s\":\"x").append(i).append("\"}");
        }
        // With a filter, the records are read whole, filtered, then limited: the limit slices.
        final var table = new JSONReader(JSONOptions.defaults()).read(json.append("]").toString(),
                ScanOptions.builder().limit(2).filter(RowFilter.compare("a", FilterOp.GE, 0L)).build()).value();
        final var access = Internals.access();
        for (final var column : table.columns()) {
            assertEquals(0, access.start(column), column.name());
        }
        assertEquals(2, ((long[]) access.buffer(table.column("a").value().orElseThrow())).length);
        assertEquals(List.of(0L, 1L), column(table, "a"));
    }

    @Test
    void testTheProjectionSelectsColumnsAndAnUnknownOneIsInvalid() {
        final var reader = new JSONReader(JSONOptions.defaults());
        final var table = reader.read("[{\"a\":1,\"b\":2,\"c\":3}]",
                ScanOptions.builder().projection(List.of("c", "a")).build()).value();
        assertEquals(List.of("c", "a"), table.schema().fields().stream().map(field -> field.name()).toList());
        assertEquals(Kind.INVALID, reader.read("[{\"a\":1}]", ScanOptions.builder().projection(List.of("z"))
                .build()).error().kind());
    }

    @Test
    void testBytesTheEncodingDoesNotDecodeAreCorrupt() {
        final var bytes = new byte[]{'[', (byte) 0xff, ']'};
        assertEquals(Kind.CORRUPT, new JSONReader(JSONOptions.defaults()).read(new ByteArrayInputStream(bytes),
                ScanOptions.defaults()).error().kind());
    }

    // one integer width and empty input on every path

    @Test
    void testAColumnNullInTheFirst1000RecordsIsNumeric() throws URISyntaxException {
        final var sparse = fixture("sparse.jsonl");
        try (final var engine = SQLEngine.open(EngineOptions.builder().external(true).build()).value()) {
            assertEquals(List.of(List.of(1100L, 1199L)), values(engine, "SELECT MIN(v), MAX(v) FROM '" + sparse + "'"));
            assertEquals(List.of(List.of(49L)), values(engine, "SELECT COUNT(*) FROM '" + sparse + "' WHERE v > 1150"));
        }
    }

    @Test
    void testASampleInferredIntegerWidensToInt64() throws URISyntaxException {
        final var wide = fixture("wide.jsonl");
        try (final var engine = SQLEngine.open(EngineOptions.builder().external(true).build()).value()) {
            // SUM of an int64 is a DECIMAL, which cannot overflow.
            assertEquals(List.of(List.of(1200L, 101199L, new Decimal(BigInteger.valueOf(10169400), 0))),
                    values(engine, "SELECT COUNT(*), MAX(v), SUM(v) FROM '" + wide + "'"));
            assertEquals(List.of(List.of(100L)), values(engine, "SELECT COUNT(*) FROM '" + wide + "' WHERE v > 1000"));
        }
    }

    @Test
    void testSQLAndDataFrameIOReadJsonLinesAgreeOnTheSchema() throws URISyntaxException {
        try (final var engine = SQLEngine.open(EngineOptions.builder().external(true).build()).value()) {
            for (final var path : List.of(fixture("sparse.jsonl"), fixture("wide.jsonl"))) {
                final var frame = DataFrame.read(new LocalStorage(), Location.file(path), JSONOptions.ndjson(),
                        ScanOptions.defaults()).value();
                final var table = frame.execute().value();
                final var query = engine.execute("SELECT * FROM '" + path + "'").value();
                assertEquals(List.of(DataType.INT64, DataType.INT64), types(table), path);
                assertEquals(types(table), types(query), path);
            }
        }
    }

    // File reads: brackets in strings, option names, malformed records and long numbers.

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"float|2.5", "string|\"x\""})
    void testALateKindInAnIntegerColumnIsASchemaError(final String kind, final String late,
            @TempDir final Path directory) throws IOException {
        final var path = directory.resolve("late_" + kind + ".jsonl");
        final var lines = new ArrayList<String>();
        for (var id = 0; id < 1100; id++) {
            lines.add("{\"id\": " + id + ", \"v\": " + id + "}");
        }
        lines.add("{\"id\": 1100, \"v\": " + late + "}");
        Files.writeString(path, String.join("\n", lines));
        try (final var engine = SQLEngine.open(EngineOptions.builder().external(true).build()).value()) {
            final var error = failsWith(engine.execute("SELECT SUM(v) FROM '" + path + "'"), Kind.SCHEMA);
            for (final var part : List.of("late_" + kind + ".jsonl", "record 1101", "\"v\"", "int64")) {
                assertTrue(error.message().contains(part), error.message());
            }
            for (final var part : List.of("ClassCastException", "IndexOutOfBounds", "cannot be cast")) {
                assertFalse(error.message().contains(part), error.message());
            }
        }
    }

    @Test
    void testAnInferredIntegerIsInt64WhicheverReaderRuns(@TempDir final Path directory) throws IOException {
        final var text = "[{\"a\": 1}, {\"a\": 2}]";
        final var path = directory.resolve("a.json");
        Files.writeString(path, text);
        final var tables = new ArrayList<>(reads(Location.file(path.toString())));
        tables.add(read(text));
        for (final var table : tables) {
            assertEquals(DataType.INT64, type(table, "a"));
        }
    }

    @Test
    void testEmptyInputIsAnEmptyTable(@TempDir final Path directory) throws IOException {
        for (final var name : List.of("e.json", "e.jsonl")) {
            final var path = directory.resolve(name);
            Files.writeString(path, "");
            for (final var table : reads(Location.file(path.toString()))) {
                assertEquals(0, table.size(), name);
            }
        }
        assertEquals(0, read("").size());
        assertEquals(0, read(" \n\t").size());
    }

    /**
     * Brackets inside strings do not count toward the depth, on each read path.
     */
    @Test
    void testBracketsInsideStringsDoNotCount(@TempDir final Path directory) throws IOException {
        final var text = "\"" + "[".repeat(600) + "\"";
        final var array = file(directory, "a.json", "[{\"v\":" + text + "}]");
        final var lines = file(directory, "a.jsonl", "{\"v\":" + text + "}\n");
        final var results = new ArrayList<Result<Table, ErrorDetails>>();
        results.add(new JSONReader(JSONOptions.defaults()).read(DISK, array, ScanOptions.defaults()));
        results.add(new JSONReader(JSONOptions.builder().lines(true).build()).read(DISK, lines,
                ScanOptions.defaults()));
        results.addAll(drain(new JSONReader(JSONOptions.defaults()), lines));
        results.add(attempt("[{\"v\":" + text + "}]"));
        for (final var result : results) {
            assertTrue(result.ok(), result::toString);
        }
    }

    @Test
    void testReadBatchesReadsAJsonlFileAsJSONLines(@TempDir final Path directory) throws IOException {
        final var location = file(directory, "t.jsonl", "{\"a\":1}\n{\"a\":2}\n");
        final var rows = new ArrayList<Map<String, Object>>();
        drain(new JSONReader(JSONOptions.defaults()), location).forEach(batch -> rows.addAll(batch.value().rows()));
        assertEquals(List.of(Map.of("a", 1L), Map.of("a", 2L)), rows);
    }

    /**
     * An option out of its range is invalid, and the error names it: {@code sample}, {@code limit}, {@code depth} or
     * {@code maxRecordBytes}.
     */
    @Test
    void testAnOptionOutOfItsRangeIsInvalidNamingIt(@TempDir final Path directory) throws IOException {
        final var location = file(directory, "t.json", "[{\"a\":1}]");
        for (final var entry : List.of(Map.entry("sample", JSONOptions.builder().sample(0).build()),
                Map.entry("limit", JSONOptions.builder().limit(0).build()),
                Map.entry("depth", JSONOptions.builder().depth(-1).build()),
                Map.entry("maxRecordBytes", JSONOptions.builder().maxRecordBytes(0).build()))) {
            final var reader = new JSONReader(entry.getValue());
            failsWith(reader.read(DISK, location, ScanOptions.defaults()), Kind.INVALID,
                    "JSONOptions." + entry.getKey() + " must be at least");
            failsWith(drain(reader, location).getFirst(), Kind.INVALID);
        }
    }

    /**
     * Records malformed alone that join into a valid array fail at their place.
     */
    @Test
    void testLinesThatJoinIntoAValidArrayFailAtTheirLine(@TempDir final Path directory) throws IOException {
        for (final var text : List.of("{\"a\":1}\n{\"a\":2}, {\"a\":3\n\"b\":4}\n", "{\"a\":1}\n{\"a\":2},{\"a\":3}\n",
                "{\"a\":1}\n{\"a\":2}]\n[{\"a\":3}\n", "{\"a\":1}\n{\"a\":\"x\n\"}\n")) {
            final var location = file(directory, "t.jsonl", text);
            final var reader = new JSONReader(JSONOptions.defaults());
            final var error = failsWith(reader.read(DISK, location, ScanOptions.defaults()), Kind.CORRUPT);
            assertTrue(error.message().contains("on line 2"), text + ": " + error.message());
            assertFalse(drain(reader, location).getLast().ok(), text);
        }
    }

    @Test
    void testAPermissiveReadSkipsOnlyTheMalformedRecord(@TempDir final Path directory) throws IOException {
        final var rows = new ArrayList<String>();
        final var expected = new ArrayList<Object>();
        for (var i = 0; i < 50; i++) {
            rows.add("{\"a\":" + i + "}");
            if (i != 20) {
                expected.add((long) i);
            }
        }
        rows.set(20, "{\"a\":}");
        final var permissive = new JSONReader(JSONOptions.builder().strict(false).build());
        for (final var entry : List.of(Map.entry(file(directory, "t.jsonl", String.join("\n", rows) + "\n"),
                "on line 21"),
                Map.entry(file(directory, "t.json", "[" + String.join(",", rows) + "]"),
                        "at array element 21"))) {
            final var read = permissive.read(DISK, entry.getKey(), ScanOptions.defaults()).value();
            assertEquals(expected, column(read, "a"));
            failsWith(new JSONReader(JSONOptions.defaults()).read(DISK, entry.getKey(), ScanOptions.defaults()),
                    Kind.CORRUPT, entry.getValue());
        }
    }

    /**
     * A malformed number token is corrupt beside a long integer.
     */
    @ParameterizedTest(name = "{0} is corrupt beside a long integer")
    @CsvSource(delimiter = '|', value = {"1-2", "-", "0123", "1.", ".5", "1e", "--1"})
    void testIsCorruptBesideALongInteger(final String token) {
        failsWith(attempt("[{\"big\":12345678901234567890123,\"a\":" + token + "}]"), Kind.CORRUPT);
    }
}
