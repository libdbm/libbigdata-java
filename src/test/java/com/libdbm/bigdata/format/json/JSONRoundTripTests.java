package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests round trips between formats through {@link CSVReader}, {@link JSONReader}, {@link JSONWriter} and
 * {@link CSVWriter}: CSV to JSON array, CSV to JSON Lines, JSON to CSV, large dataset round-trips and format detection.
 */
class JSONRoundTripTests {

    private final LocalStorage local = new LocalStorage();
    @TempDir
    Path directory;

    private static String large() {
        final var buffer = new StringBuilder("id,value,category\n");
        for (int i = 0; i < 10000; i++) {
            buffer.append(i).append(',').append(i * 2.5).append(",cat").append(i % 10).append('\n');
        }
        return buffer.toString();
    }

    private static Map<String, Object> row(final long id, final String name) {
        final var row = new LinkedHashMap<String, Object>();
        row.put("id", id);
        row.put("name", name);
        return row;
    }

    private Location location(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private Location file(final String name, final String content) throws IOException {
        Files.writeString(directory.resolve(name), content);
        return location(name);
    }

    private String content(final String name) throws IOException {
        return Files.readString(directory.resolve(name));
    }

    private Table csv(final Location location) {
        return csv(location, CSVOptions.defaults());
    }

    private Table csv(final Location location, final CSVOptions options) {
        return new CSVReader(options).read(local, location, ScanOptions.defaults()).value();
    }

    private Table json(final Location location) {
        return json(location, JSONOptions.defaults());
    }

    private Table json(final Location location, final JSONOptions options) {
        return new JSONReader(options).read(local, location, ScanOptions.defaults()).value();
    }

    private void writeJSON(final Location location, final Table table) {
        writeJSON(location, table, JSONOptions.defaults());
    }

    private void writeJSON(final Location location, final Table table, final JSONOptions options) {
        assertTrue(new JSONWriter(options).write(local, location, table).ok());
    }

    private void writeCSV(final Location location, final Table table) {
        assertTrue(new CSVWriter(CSVOptions.defaults()).write(local, location, table).ok());
    }

    // CSV to JSON Array

    @Test
    void testRoundTripsBasicData() throws IOException {
        final var df = csv(file("input.csv", """
                id,name,age,score
                1,Alice,30,95.5
                2,Bob,25,87.3
                3,Charlie,35,92.0"""));

        final var target = location("output.json");
        writeJSON(target, df);

        final var table = json(target);
        assertEquals(3, table.size());
        assertEquals(4, table.width());

        assertEquals("Alice", table.row(0).get("name"));
        assertEquals(30L, table.row(0).get("age"));
        assertEquals(95.5, table.row(0).get("score"));
        assertEquals("Charlie", table.row(2).get("name"));

        final var text = content("output.json");
        assertTrue(text.contains("["));
        assertTrue(text.contains("]"));
        assertTrue(text.contains("\"name\""));
    }

    @Test
    void testHandlesNullValues() throws IOException {
        final var options = CSVOptions.builder().nulls(Set.of("", "NULL", "null", "NA")).build();
        final var df = csv(file("nulls.csv", """
                id,name,value
                1,Alice,100
                2,,200
                3,Charlie,
                4,David,0"""), options);

        final var target = location("nulls.json");
        writeJSON(target, df);

        final var table = json(target);
        assertNull(table.row(1).get("name"));
        assertNull(table.row(2).get("value"));
        assertEquals(0L, table.row(3).get("value"));
    }

    @Test
    void testPreservesDataTypes() throws IOException {
        final var df = csv(file("types.csv", """
                int_col,float_col,bool_col,string_col
                42,3.14,true,hello
                100,2.718,false,world
                -5,0.0,true,test"""));
        final var target = location("types.json");
        writeJSON(target, df);

        final var table = json(target);
        assertEquals(42L, table.row(0).get("int_col"));
        assertEquals(3.14, table.row(0).get("float_col"));
        assertEquals(true, table.row(0).get("bool_col"));
        assertEquals(false, table.row(1).get("bool_col"));
        assertEquals(-5L, table.row(2).get("int_col"));
    }

    // CSV to JSON Lines

    @Test
    void testRoundTripsToJsonlFormat() throws IOException {
        final var df = csv(file("input.csv", """
                id,name,score
                1,Alice,95.5
                2,Bob,87.3
                3,Charlie,92.0"""));

        final var target = location("output.jsonl");
        writeJSON(target, df);

        final var lines = content("output.jsonl").split("\n", -1);
        assertEquals(3, lines.length);
        assertTrue(lines[0].contains("{\"id\":1"));
        assertTrue(lines[0].contains("\"name\":\"Alice\""));
        assertFalse(lines[0].contains("["));

        final var table = json(target);
        assertEquals(3, table.size());
        assertEquals("Alice", table.row(0).get("name"));
        assertEquals(92.0, table.row(2).get("score"));
    }

    @Test
    void testExplicitlyUsesJsonLinesFormat() throws IOException {
        final var df = csv(file("input.csv", """
                product,price,quantity
                Widget A,10.99,100
                Widget B,25.50,50
                Widget C,15.00,75"""));

        final var target = location("products.json");
        writeJSON(target, df, JSONOptions.ndjson());

        final var lines = content("products.json").strip().split("\n", -1);
        assertEquals(3, lines.length);

        for (final var line : lines) {
            final var value = assertInstanceOf(Map.class, JSON.parse(line).value());
            assertTrue(value.containsKey("product"));
            assertTrue(value.containsKey("price"));
        }

        final var table = json(target, JSONOptions.ndjson());
        assertEquals(3, table.size());
        assertEquals("Widget A", table.row(0).get("product"));
        assertEquals(25.50, table.row(1).get("price"));
    }

    // JSON to CSV

    @Test
    void testConvertsJsonArrayToCsv() throws IOException {
        final var df = json(file("input.json", """
                [
                  {"id": 1, "name": "Alice", "age": 30},
                  {"id": 2, "name": "Bob", "age": 25},
                  {"id": 3, "name": "Charlie", "age": 35}
                ]"""));

        final var target = location("output.csv");
        writeCSV(target, df);

        final var table = csv(target);
        assertEquals(3, table.size());
        assertEquals("Alice", table.row(0).get("name"));
        assertEquals(25L, table.row(1).get("age"));

        final var text = content("output.csv");
        assertTrue(text.contains("id,name,age"));
        assertTrue(text.contains("1,Alice,30"));
    }

    @Test
    void testConvertsJsonLinesToCsv() throws IOException {
        final var df = json(file("input.jsonl", """
                {"id": 1, "product": "Widget A", "price": 10.99}
                {"id": 2, "product": "Widget B", "price": 25.50}
                {"id": 3, "product": "Widget C", "price": 15.00}"""));

        final var target = location("output.csv");
        writeCSV(target, df);

        final var table = csv(target);
        assertEquals(3, table.size());
        assertEquals("Widget A", table.row(0).get("product"));
        assertEquals(25.50, table.row(1).get("price"));
    }

    @Test
    void testHandlesMissingFieldsInJsonLines() throws IOException {
        final var df = json(file("sparse.jsonl", """
                {"id": 1, "name": "Alice", "age": 30}
                {"id": 2, "name": "Bob"}
                {"id": 3, "age": 35}
                {"id": 4, "name": "David", "age": 28, "city": "NYC"}"""));

        assertEquals(4, df.size());
        assertEquals(4, df.width()); // id, name, age, city

        assertNull(df.row(1).get("age"));
        assertNull(df.row(2).get("name"));
        assertEquals("NYC", df.row(3).get("city"));

        final var target = location("sparse.csv");
        writeCSV(target, df);

        final var options = CSVOptions.builder().nulls(Set.of("", "NULL", "null")).build();
        final var table = csv(target, options);
        assertNull(table.row(1).get("age"));
        assertNull(table.row(2).get("name"));
    }

    // Large dataset round-trips

    @Test
    void testHandles10KRowsInJsonArrayFormat() throws IOException {
        final var df = csv(file("large.csv", large()));

        final var target = location("large.json");
        writeJSON(target, df);

        final var table = json(target);
        assertEquals(10000, table.size());
        assertEquals(0L, table.row(0).get("id"));
        assertEquals(24997.5, table.row(9999).get("value"));
        assertEquals("cat0", table.row(500).get("category"));
    }

    @Test
    void testHandles10KRowsInJsonLinesFormat() throws IOException {
        final var df = csv(file("large.csv", large()));

        final var target = location("large.jsonl");
        writeJSON(target, df);

        final var size = Files.size(directory.resolve("large.jsonl"));
        assertTrue(size > 100000, "size " + size); // Should be > 100KB

        final var table = json(target);
        assertEquals(10000, table.size());
        assertEquals(0L, table.row(0).get("id"));
        assertEquals(24997.5, table.row(9999).get("value"));
    }

    // Format detection

    @Test
    void testAutoDetectsJsonLinesFromJsonlExtension() throws IOException {
        final var df = Table.rows("t", List.of(row(1L, "Alice"), row(2L, "Bob"))).value();

        final var target = location("data.jsonl");
        writeJSON(target, df);

        final var text = content("data.jsonl");
        assertTrue(text.contains("\n"));
        assertFalse(text.contains("["));

        assertEquals(2, json(target).size());
    }

    @Test
    void testAutoDetectsJsonArrayFromJsonExtension() throws IOException {
        final var df = Table.rows("t", List.of(row(1L, "Alice"), row(2L, "Bob"))).value();

        final var target = location("data.json");
        writeJSON(target, df);

        final var text = content("data.json");
        assertTrue(text.contains("["));
        assertTrue(text.contains("]"));

        assertEquals(2, json(target).size());
    }
}
