package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JSON objects read as DuckDB's {@code read_json} reads them. An object is a STRUCT, or a MAP when its keys are
 * unstable, values of different kinds are JSON text, flattening is opt-in, inferred columns are capped, and long
 * numbers and nested objects read as they read alone.
 */
class JSONNestingTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    private Path directory;

    private static Table read(final String text) {
        return ok(new JSONReader(JSONOptions.defaults()).read(text, ScanOptions.defaults()));
    }

    private static List<Object> values(final Table table, final String name) {
        return table.column(name).value().orElseThrow().values();
    }

    /**
     * Each field's type, its children within angle brackets.
     */
    private static String types(final Table table) {
        return table.schema().fields().stream().map(JSONNestingTests::type).collect(Collectors.joining(" "));
    }

    private static String type(final Field field) {
        return field.name() + ":" + shape(field);
    }

    private static String shape(final Field field) {
        return switch (field.type()) {
            case STRUCT -> "struct<" + field.children().stream().map(JSONNestingTests::type)
                    .collect(Collectors.joining(" ")) + ">";
            case LIST -> "list<" + shape(field.children().getFirst()) + ">";
            case MAP -> "map<" + shape(field.children().getFirst().children().getFirst()) + ","
                    + shape(field.children().getFirst().children().get(1)) + ">";
            default -> field.type().label();
        };
    }

    private static Map<String, Object> map(final Object... pairs) {
        final var out = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put((String) pairs[i], pairs[i + 1]);
        }
        return out;
    }

    private Location file(final String name, final String text) throws Exception {
        final var path = directory.resolve(name);
        Files.writeString(path, text, StandardCharsets.UTF_8);
        return Location.file(path.toString());
    }

    @Test
    void testAnObjectIsASTRUCTANULLObjectANULL() {
        final var table = read("[{\"id\":1,\"info\":{\"a\":1,\"b\":\"x\"}},{\"id\":2,\"info\":null},"
                + "{\"id\":3,\"info\":{\"a\":2}}]");
        assertEquals("id:int64 info:struct<a:int64 b:string>", types(table));
        assertEquals(Arrays.asList(map("a", 1L, "b", "x"), null, map("a", 2L, "b", null)), values(table, "info"));
    }

    @Test
    void testAnObjectOfUnstableKeysIsAMAP() {
        final var rows = IntStream.range(0, 30).mapToObj(i -> map("tags", map("k" + i, (long) i))).toList();
        final var table = read(JSON.write(rows));
        assertEquals("tags:map<string,int64>", types(table));
        assertEquals(map("k3", 3L), values(table, "tags").get(3));
    }

    @Test
    void testAnObjectOfMoreThan200KeysIsAMAP() {
        final var members = new LinkedHashMap<String, Object>();
        for (var k = 0; k < 201; k++) {
            members.put("k" + k, k * 1.5);
        }
        final var table = read(JSON.write(List.of(map("m", members))));
        assertEquals("m:map<string,float64>", types(table));
        assertEquals(201, ((Map<?, ?>) values(table, "m").getFirst()).size());
    }

    @Test
    void testAnObjectThatIsAlwaysEmptyIsAMAP() {
        final var table = read("[{\"p\":{}},{\"p\":{}}]");
        assertEquals("p:map<string,string>", types(table));
        assertEquals(List.of(Map.of(), Map.of()), values(table, "p"));
    }

    @Test
    void testValuesOfDifferentKindsAreJSONText() {
        final var table = read("[{\"v\":{\"a\":[1,2]}},{\"v\":5},{\"v\":\"x\"}]");
        assertEquals("v:string", types(table));
        assertEquals(List.of("{\"a\":[1,2]}", "5", "x"), values(table, "v"));
    }

    @Test
    void testAListOfObjectsIsALISTOfSTRUCT() {
        final var table = read("[{\"l\":[{\"a\":1},{\"a\":2.5}]},{\"l\":[]}]");
        assertEquals("l:list<struct<a:float64>>", types(table));
        assertEquals(List.of(List.of(map("a", 1.0), map("a", 2.5)), List.of()), values(table, "l"));
    }

    @Test
    void testASTRUCTAndAMAPWrittenAsJSONLinesReadBack() throws Exception {
        final var pair = Field.nested("key_value", DataType.STRUCT, List.of(Field.of("key", DataType.STRING, false),
                Field.of("value", DataType.INT64))).withNullable(false);
        final var schema = new Schema(List.of(
                Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
                        Field.of("b", DataType.STRING))),
                Field.nested("m", DataType.MAP, List.of(pair))));
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 20; i++) {
            final var row = new HashMap<String, Object>();
            row.put("s", i == 4 ? null : map("a", (long) i, "b", "b" + i));
            row.put("m", map("key" + i, (long) i, "other" + i, (long) -i));
            rows.add(row);
        }
        final var table = ok(Table.rows("t", rows, schema));
        final var location = Location.file(directory.resolve("t.jsonl").toString());
        ok(new JSONWriter(JSONOptions.ndjson()).write(LOCAL, location, table));
        final var back = ok(new JSONReader(JSONOptions.defaults()).read(LOCAL, location, ScanOptions.defaults()));
        assertEquals("s:struct<a:int64 b:string> m:map<string,int64>", types(back));
        assertEquals(table.rows(), back.rows());
    }

    @Test
    void testFlatteningIsOptIn() {
        final var table = ok(new JSONReader(JSONOptions.builder().flatten(true).build()).read(
                "[{\"u\":{\"name\":\"a\"}}]", ScanOptions.defaults()));
        assertEquals(List.of("a"), values(table, "u.name"));
    }

    @Test
    void testColumnsPastMaxColumnsAreKindLimit() {
        final var reader = new JSONReader(JSONOptions.builder().maxColumns(3).build());
        final var error = failsWith(reader.read("[{\"a\":1,\"b\":2,\"c\":3,\"d\":4}]", ScanOptions.defaults()),
                Kind.LIMIT);
        assertTrue(error.message().contains("3 columns"), error.message());
        // STRUCT members count; MAP keys do not.
        failsWith(reader.read("[{\"s\":{\"a\":1,\"b\":2,\"c\":3}}]", ScanOptions.defaults()), Kind.LIMIT);
        final var members = new LinkedHashMap<String, Object>();
        for (var k = 0; k < 300; k++) {
            members.put("k" + k, (long) k);
        }
        assertEquals(1, ok(reader.read(JSON.write(List.of(map("m", members))), ScanOptions.defaults())).size());
    }

    /**
     * A late record whose struct value has a member the sample did not see.
     */
    @Test
    void testALaterRecordThatDoesNotFitTheSampleIsKindSchema() throws Exception {
        final var location = file("late.jsonl", "{\"s\":{\"a\":1}}\n{\"s\":{\"a\":2}}\n{\"s\":{\"a\":3,\"z\":true}}\n");
        final var reader = new JSONReader(JSONOptions.builder().sample(2).build());
        try (var batches = reader.batches(LOCAL, location, 1, ScanOptions.defaults(), null)) {
            final var results = batches.toList();
            final var error = failsWith(results.getLast(), Kind.SCHEMA);
            assertEquals("JSON value at \"s\" is an object with a member \"z\", where its column is struct: pass an "
                    + "explicit schema or a larger sample", error.message());
        }
    }

    /**
     * Long numbers and nested objects read in a file of records as they read alone.
     */
    @Test
    void testLongNumbersAndNestedObjectsReadAsTheyReadAlone() throws Exception {
        final var text = "{\"n\":18446744073709551615,\"d\":0.12345678901234567890,\"o\":{\"p\":1}}\n"
                + "{\"n\":1,\"d\":0.5,\"o\":{\"p\":2}}\n";
        for (final var location : List.of(file("t.jsonl", text),
                file("t.json", "[" + String.join(",", text.strip().split("\n")) + "]"))) {
            final var table = ok(new JSONReader(JSONOptions.defaults()).read(LOCAL, location,
                    ScanOptions.defaults()));
            assertEquals(new BigInteger("18446744073709551615"), values(table, "n").getFirst());
            assertEquals(DataType.DECIMAL, table.schema().field("d").orElseThrow().type());
            assertEquals(List.of(map("p", 1L), map("p", 2L)), values(table, "o"));
        }
    }

    /**
     * An exact number inside JSON text stays a JSON number, never a string.
     */
    @Test
    void testExactNumbersInJSONTextStayNumbers() {
        final var table = read("[{\"v\":{\"d\":0.12345678901234567890,\"n\":18446744073709551615}},{\"v\":5}]");
        assertEquals("v:string", types(table));
        assertEquals(List.of("{\"d\":0.12345678901234567890,\"n\":18446744073709551615}", "5"), values(table, "v"));
    }

    /**
     * SQL over a JSON file selects a STRUCT column whole.
     */
    @Test
    void testSQLSelectsASTRUCTWhole() throws Exception {
        final var location = file("t.json", "[{\"id\":1,\"info\":{\"a\":1,\"b\":\"x\"}},{\"id\":2,\"info\":null}]");
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            final var table = ok(engine.execute("SELECT info FROM '" + location.path() + "' ORDER BY id"));
            assertEquals("info:struct<a:int64 b:string>", types(table));
            assertEquals(Arrays.asList(map("a", 1L, "b", "x"), null), values(table, "info"));
        }
    }

    /**
     * A list of scalars has an element of its items' common type, so mixed items read as text and integers as int64.
     */
    @Test
    void testAListOfScalarsHasAnElementOfTheItemsCommonType() {
        final var table = read("{\"l\":[1,\"a\"],\"m\":[1,2],\"n\":[1,2.5]}\n{\"l\":[2],\"m\":[3],\"n\":null}\n");
        assertEquals("l:list<string> m:list<int64> n:list<decimal>", types(table));
        assertEquals(List.of(List.of("1", "a"), List.of("2")), values(table, "l"));
        assertEquals(List.of(List.of(1L, 2L), List.of(3L)), values(table, "m"));
        // A decimal inside a nested value is held unscaled, at the element's scale of 1.
        assertEquals(Arrays.asList(List.of(BigInteger.TEN, BigInteger.valueOf(25)), null), values(table, "n"));
    }
}
