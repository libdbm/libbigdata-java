package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A whole JSON read decodes each record's members into one value list a key, with no map a record:
 * the schema is the one the maps gave, a skipped record leaves nothing in the lists,
 * and flattening, duplicate keys, the surrogate check and {@code expand} read as before.
 */
class ListsTests {

    private static final ScanOptions WHOLE = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    private static final JSONOptions LENIENT = JSONOptions.builder().strict(false).build();

    private static final JSONOptions FLAT = JSONOptions.builder().flatten(true).build();

    private static Table read(final JSONOptions options, final String text) {
        return ok(new JSONReader(options).read(text, WHOLE));
    }

    private static List<Map<String, Object>> rows(final Table table) {
        return table.rows();
    }

    private static Map<String, Object> row(final Object... pairs) {
        final var out = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put((String) pairs[i], pairs[i + 1]);
        }
        return out;
    }

    private static List<String> names(final Table table) {
        return table.schema().names();
    }

    @Test
    void testKeysInAnyOrderAndAKeySeenLateKeepTheirFirstSeenOrder() {
        final var table = read(JSONOptions.defaults(), """
                {"b":"x","a":1}
                {"a":2,"b":"y"}
                {"a":3}
                {"c":true,"b":"z"}
                """);
        assertEquals(List.of("b", "a", "c"), names(table));
        assertEquals(List.of(DataType.STRING, DataType.INT64, DataType.BOOLEAN),
                table.schema().fields().stream().map(Field::type).toList());
        assertEquals(List.of(row("b", "x", "a", 1L, "c", null), row("b", "y", "a", 2L, "c", null),
                row("b", null, "a", 3L, "c", null), row("b", "z", "a", null, "c", true)), rows(table));
    }

    @Test
    void testAColumnWidensOverEveryRecord() {
        final var table = read(JSONOptions.defaults(), """
                {"n":1,"m":1,"s":"2024-01-02"}
                {"n":2.5,"m":"a","s":"2024-01-03"}
                """);
        assertEquals(List.of(DataType.DECIMAL, DataType.STRING, DataType.DATE),
                table.schema().fields().stream().map(Field::type).toList());
        assertEquals(List.of(2, 1), List.of(table.schema().fields().getFirst().precision(),
                table.schema().fields().getFirst().scale()));
        assertEquals("1", table.column("m").value().orElseThrow().value(0));
    }

    @Test
    void testAMalformedRecordBetweenGoodOnesLeavesTheListsAligned() {
        // The second record introduces z and fails within its text, the third after its closing brace.
        final var text = """
                {"a":1,"b":"x"}
                {"z":9,"a":2,"b":
                {"a":3,"y":4} trailing
                {"b":"w","a":5}
                """;
        final var table = read(LENIENT, text);
        assertEquals(List.of("a", "b"), names(table));
        assertEquals(List.of(row("a", 1L, "b", "x"), row("a", 5L, "b", "w")), rows(table));
        failsWith(new JSONReader(JSONOptions.defaults()).read(text, WHOLE), Kind.CORRUPT,
                "Invalid JSON on line 2: Unexpected end of input (at character 18)");
    }

    @Test
    void testAMalformedArrayElementIsSkippedAndTheListsStayAligned() {
        final var table = read(LENIENT, "[{\"a\":1},7,{\"b\":2},\"x\",{\"a\":3,\"b\":4}]");
        assertEquals(List.of(row("a", 1L, "b", null), row("a", null, "b", 2L), row("a", 3L, "b", 4L)),
                rows(table));
        failsWith(new JSONReader(JSONOptions.defaults()).read("[{\"a\":1},7]", WHOLE), Kind.CORRUPT,
                "Expected a JSON object at array element 1, got a number");
    }

    @Test
    void testADuplicateKeyKeepsItsLastValueAtItsFirstPlace() {
        final var table = read(JSONOptions.defaults(), "{\"a\":1,\"b\":2,\"a\":3}\n{\"b\":4}\n");
        assertEquals(List.of(row("a", 3L, "b", 2L), row("a", null, "b", 4L)), rows(table));
        final var flat = read(FLAT, "{\"x\":{\"p\":1},\"y\":0,\"x\":{\"q\":2}}\n");
        assertEquals(List.of(row("y", 0L, "x.q", 2L)), rows(flat));
    }

    @Test
    void testFlattenPutsNestedMembersInTheListsOfTheirDottedKeys() {
        final var table = read(FLAT, """
                {"id":1,"u":{"n":"a","g":{"c":"x"}}}
                {"u":{"g":{"c":"y","z":"1"}},"id":2}
                {"id":3,"u":{}}
                """);
        assertEquals(List.of("id", "u.n", "u.g.c", "u.g.z"), names(table));
        assertEquals(List.of(row("id", 1L, "u.n", "a", "u.g.c", "x", "u.g.z", null),
                row("id", 2L, "u.n", null, "u.g.c", "y", "u.g.z", "1"),
                row("id", 3L, "u.n", null, "u.g.c", null, "u.g.z", null)), rows(table));
    }

    @Test
    void testAFlattenedCollisionFailsUnlessItsRecordIsSkipped() {
        failsWith(new JSONReader(FLAT).read("{\"a\":1}\n{\"a\":{\"b\":1},\"a.b\":2}\n", WHOLE), Kind.CORRUPT,
                "JSON flattening produced the duplicate field \"a.b\": a literal key and a nested path collide on "
                        + "it. Read with flatten(false), or rename the field.");
        final var lenient = FLAT.toBuilder().strict(false).build();
        final var table = read(lenient, "{\"a\":1}\n{\"a\":{\"b\":1},\"a.b\":2\n{\"a\":3}\n");
        assertEquals(List.of(row("a", 1L), row("a", 3L)), rows(table));
    }

    @Test
    void testATooLargeRecordCountFailsBeforeACollision() {
        final var scan = ScanOptions.builder().maxRows(1L).maxBytes(null).build();
        failsWith(new JSONReader(FLAT).read("{\"a\":{\"b\":1},\"a.b\":2}\n{\"a\":1}\n", scan), Kind.LIMIT);
    }

    @Test
    void testTextThatCouldHoldASurrogateIsCheckedAndReadAsBefore() {
        final var table = read(JSONOptions.defaults(), "{\"s\":\"a\"}\n{\"s\":\"\\ud83d\\ude00\",\"t\":1}\n");
        assertEquals(List.of(row("s", "a", "t", null), row("s", "\ud83d\ude00", "t", 1L)), rows(table));
        failsWith(new JSONReader(JSONOptions.defaults()).read("{\"s\":\"a\"}\n{\"s\":\"\\ud800\"}\n", WHOLE),
                Kind.CORRUPT, "Invalid JSON on line 2: JSON string \"\\ud800\" holds an unpaired UTF-16 surrogate");
        failsWith(new JSONReader(JSONOptions.defaults()).read("[{\"s\":\"a\"},{\"s\":\"\\udc00\"}]", WHOLE),
                Kind.CORRUPT, "JSON string \"\\udc00\" holds an unpaired UTF-16 surrogate");
    }

    @Test
    void testTheDepthCapHoldsWithinARecord() {
        final var deep = "[".repeat(JSON.DEPTH) + "]".repeat(JSON.DEPTH);
        failsWith(new JSONReader(JSONOptions.defaults()).read("{\"a\":" + deep + "}\n", WHOLE), Kind.CORRUPT,
                "Invalid JSON on line 1: Nesting deeper than 512 (at character " + (5 + JSON.DEPTH) + ")");
        failsWith(new JSONReader(JSONOptions.defaults()).read("[{\"a\":" + deep + "}]", WHOLE), Kind.CORRUPT,
                "Invalid JSON: Nesting deeper than 512 (at character " + (6 + JSON.DEPTH - 1) + ")");
    }

    @Test
    void testALimitKeepsOnlyTheKeysOfTheRecordsItKeeps() {
        final var scan = ScanOptions.builder().maxRows(null).maxBytes(null).limit(2).build();
        final var table = ok(new JSONReader(JSONOptions.defaults()).read("{\"a\":1}\n{\"b\":2}\n{\"c\":3}\n",
                scan));
        assertEquals(List.of(row("a", 1L, "b", null), row("a", null, "b", 2L)), rows(table));
    }

    @Test
    void testExpandStillMakesRowsOfEachRecordsArrays() {
        final var options = JSONOptions.builder().expand(true).build();
        final var table = read(options, "{\"id\":1,\"v\":[1,2]}\n{\"id\":2,\"v\":[]}\n{\"id\":3,\"v\":[3]}\n");
        assertEquals(List.of(row("id", 1L, "v", 1L), row("id", 1L, "v", 2L), row("id", 3L, "v", 3L)),
                rows(table));
    }

    @Test
    void testAFlattenDepthOfZeroKeepsTheRecordWhole() {
        final var options = FLAT.toBuilder().depth(0).build();
        final var table = read(options, "{\"a\":1,\"b\":{\"c\":2}}\n");
        assertEquals(List.of(""), names(table));
        assertEquals(DataType.STRUCT, table.schema().fields().getFirst().type());
    }

    @Test
    void testTheListsTakeOnlyAClosedRecord() {
        final var lists = new Lists(new Records(JSONOptions.defaults()), JSONOptions.defaults());
        lists.open();
        lists.member("a", 1L);
        lists.close();
        lists.open();
        lists.member("b", 2L);
        lists.open();
        lists.member("a", 3L);
        lists.member("a", 4L);
        lists.close();
        assertEquals(2, lists.rows());
        final var expected = new LinkedHashMap<String, List<Object>>();
        expected.put("a", new ArrayList<>(List.of(1L, 4L)));
        assertEquals(expected, lists.values(2));
        assertEquals(new Schema(List.of(Field.of("a", DataType.INT64))), ok(Records.infer(lists.values(2), 10)));
    }
}
