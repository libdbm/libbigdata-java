package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * LENGTH, LEN and ARRAY_LENGTH of a LIST, and the MAP functions {@code map_contains}, {@code element_at},
 * {@code MAP(keys, values)} and {@code map_from_entries}, from Dart's {@code map_functions_test.dart}. The corpus
 * entries LEN-B112 and MAP-B111 check the answers and types against DuckDB 1.5.5; these check the messages, which are
 * DuckDB's.
 */
class MapFunctionsTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private void fails(final String sql, final Kind kind, final String message) {
        failsWith(engine.execute(sql), kind, message);
    }

    private List<Object> row(final String sql) {
        final var rows = JoinTests.values(engine, sql);
        assertEquals(1, rows.size(), sql);
        return rows.getFirst();
    }

    // A LIST length

    @Test
    void testALengthCountsAListsElements() {
        assertEquals(Arrays.asList(2L, 2L, 2L, 2L, 0L, 2L, 2L, 1L, null, null, null, 0L, 3L),
                row("SELECT length([1, 2]), len([1, 2]), array_length([1, 2]), char_length([1, 2]), length([]), "
                        + "length([[1, 2], [3]]), array_length([[1, 2], [3]], 1), length([NULL]), "
                        + "length(CAST(NULL AS INTEGER[])), array_length([1, 2], NULL), "
                        + "array_length(CAST(NULL AS INTEGER[]), 1), array_length([], 1), len('abc')"));
        assertEquals(List.of("BIGINT", "BIGINT", "BIGINT"), row("SELECT TYPEOF(length([1])), "
                + "TYPEOF(array_length([1], 1)), TYPEOF(len('abc'))"));
    }

    @Test
    void testALengthOfADimensionOtherThanOneIsUnsupported() {
        for (final var dimension : List.of("0", "2", "d")) {
            fails("SELECT array_length([1, 2], " + dimension + ") FROM (VALUES (2)) q(d)", Kind.UNSUPPORTED,
                    "array_length for lists with dimensions other than 1 not implemented");
        }
    }

    @Test
    void testALengthOfAStructAMapOrTextIsNoFunction() {
        fails("SELECT length({'a': 1})", Kind.INVALID, "No function matches length(struct)");
        fails("SELECT len(MAP {1: 2})", Kind.INVALID, "No function matches len(map)");
        fails("SELECT array_length('abc')", Kind.INVALID, "No function matches array_length(string)");
        fails("SELECT array_length([1], 1.5)", Kind.INVALID, "No function matches array_length(list, decimal)");
        fails("SELECT length([1, 2], 1)", Kind.INVALID, "LENGTH takes 1 argument, not 2");
    }

    // The map-reading functions

    @Test
    void testMapContainsAndElementAt() {
        assertEquals(Arrays.asList(true, false, null, null, false, true, true, false, "BOOLEAN"), row(
                "SELECT map_contains(MAP {1: 2}, 1), map_contains(MAP {1: 2}, 3), map_contains(MAP {1: 2}, NULL), "
                        + "map_contains(NULL, 1), map_contains(MAP {}, 1), map_contains(MAP {[1]: 2}, [1]), "
                        + "map_contains(MAP {1: 2}, '1'), map_contains(MAP {1: 2}, 1.5), "
                        + "TYPEOF(map_contains(MAP {1: 2}, 1))"));
        assertEquals(Arrays.asList(List.of(2L), List.of(), List.of(), null, List.of(2L), List.of("l"), "INTEGER[]"),
                row("SELECT element_at(MAP {1: 2}, 1), element_at(MAP {1: 2}, 3), element_at(MAP {1: 2}, NULL), "
                        + "element_at(NULL, 1), element_at(MAP {1: 2}, '1'), element_at(MAP {[1, 2]: 'l'}, [1, 2]), "
                        + "TYPEOF(element_at(MAP {1: 2}, 1))"));
    }

    @Test
    void testMapExtractKeysAndValues() {
        assertEquals(Arrays.asList(List.of(1L), List.of(), List.of(), Collections.singletonList(null), null,
                "INTEGER[]", List.of("a", "b"), List.of(1L, 2L), List.of(), "\"NULL\"[]", null, "INTEGER[][]"),
                row(
                        "SELECT map_extract(MAP {'a': 1}, 'a'), map_extract(MAP {'a': 1}, 'z'), "
                                + "map_extract(MAP {'a': 1}, NULL), map_extract(MAP {'a': NULL::INTEGER}, 'a'), "
                                + "map_extract(NULL::MAP(INTEGER, INTEGER), 1), "
                                + "TYPEOF(map_extract(MAP {'a': 1}, 'a')), map_keys(MAP {'a': 1, 'b': 2}), "
                                + "map_values(MAP {'a': 1, 'b': 2}), map_keys(MAP {}), TYPEOF(map_keys(MAP {})), "
                                + "map_keys(NULL::MAP(INTEGER, INTEGER)), TYPEOF(map_values(MAP {'a': [1]}))"));
    }

    // As DuckDB types a map function of NULL: a LIST of NULLs, or for map_contains a BOOLEAN.
    @Test
    void testAMapFunctionOfNULL() {
        assertEquals(Arrays.asList("\"NULL\"[]", "\"NULL\"[]", "\"NULL\"[]", "BOOLEAN", null), row(
                "SELECT TYPEOF(map_keys(NULL)), TYPEOF(map_values(NULL)), TYPEOF(map_extract(NULL, 1)), "
                        + "TYPEOF(map_contains(NULL, 1)), map_keys(NULL)"));
    }

    @Test
    void testAMapFunctionOfNoMapIsNoFunction() {
        fails("SELECT element_at([1, 2], 1)", Kind.INVALID, "No function matches element_at(list(int32), int32)");
        fails("SELECT map_contains([1], 1)", Kind.INVALID, "No function matches map_contains(list(int32), int32)");
        fails("SELECT map_keys([1])", Kind.INVALID, "No function matches map_keys(list(int32))");
        fails("SELECT map_extract(MAP {'a': 1})", Kind.INVALID, "MAP_EXTRACT takes 2 arguments, not 1");
        fails("SELECT map_contains(MAP {1: 2}, 'x')", Kind.INVALID, "x");
        fails("SELECT map_extract(MAP {1: 2}, '1' || '')", Kind.INVALID,
                "A MAP key of type string has no type in common with the map's keys, int32");
    }

    @Test
    void testTheNamesAndEXPLAIN() {
        final var sql = "SELECT map_extract(m, 'a'), element_at(m, 'a'), map_keys(m), map_values(m), "
                + "map_contains(m, 'a'), list_extract(l, 1), struct_extract(s, 'k'), len(l), array_length(l, 1), "
                + "char_length(l) FROM (SELECT MAP {'a': 1} AS m, [1] AS l, {'k': 1} AS s) t";
        // Named by the function, as every call is, where DuckDB writes the call (`map_extract(m, 'a')`).
        assertEquals(List.of("map_extract", "element_at", "map_keys", "map_values", "map_contains", "list_extract",
                "struct_extract", "len", "array_length", "char_length"), ok(engine.execute(sql)).schema().names());
        final var plan = JoinTests.values(engine, "EXPLAIN " + sql).toString();
        for (final var call : List.of("map_extract(", "element_at(", "map_contains(", "array_length(")) {
            assertTrue(plan.toLowerCase(Locale.ROOT).contains(call), () -> call + " in " + plan);
        }
    }

    // The builders

    @Test
    void testTheBuilders() {
        final var built = row("SELECT MAP([1, 2], ['a', 'b']), MAP([], []), MAP(), MAP(NULL, ['a']), "
                + "MAP([1, 2], [NULL, 3]), MAP([[1]], [2])[[1]], MAP([1, 2], [3, 4])[2], "
                + "map_from_entries([{'k': 1, 'v': 'a'}, {'k': 2, 'v': 'b'}]), map_from_entries([{'x': 1, 'y': 'a'}]), "
                + "map_from_entries([]), map_from_entries(NULL), TYPEOF(MAP([1, 2], [1.5, 2])), "
                + "TYPEOF(map_from_entries([{'k': 1, 'v': 'a'}]))");
        final var nulls = new LinkedHashMap<Object, Object>();
        nulls.put(1L, null);
        nulls.put(2L, 3L);
        assertEquals(Arrays.asList(Map.of(1L, "a", 2L, "b"), Map.of(), Map.of(), null, nulls, 2L, 4L, Map.of(1L, "a",
                2L, "b"), Map.of(1L, "a"), Map.of(), null, "MAP(INTEGER, DECIMAL(11,1))", "MAP(INTEGER, VARCHAR)"),
                built);
        assertEquals(Arrays.asList(Map.of("k", 1L, "v", "x"), Collections.singletonMap("a", null), List.of(1L, 2L),
                List.of(), "INTEGER[]", 1L),
                row("SELECT struct_pack(k := 1, v := 'x'), struct_pack(a := NULL), "
                        + "list_value(1, 2), list_value(), TYPEOF(list_value(1)), struct_pack(a := 1).a"));
    }

    // As DuckDB types them: map_from_entries of NULL is NULL, of an empty list a MAP of NULLs.
    @Test
    void testTheTypesOfMapFromEntriesOfNULLAndOfNothing() {
        assertEquals(List.of("\"NULL\"", "MAP(\"NULL\", \"NULL\")"), row("SELECT TYPEOF(map_from_entries(NULL)), "
                + "TYPEOF(map_from_entries([]))"));
    }

    @Test
    void testAMapOfListsOfOtherLengthsIsAnError() {
        fails("SELECT MAP([1, 2], ['a'])", Kind.INVALID, "The map key list does not align with the map value list");
        fails("SELECT MAP(k, v) FROM (VALUES ([1, 2], ['a', 'b']), ([3], ['c', 'd'])) q(k, v)", Kind.INVALID,
                "The map key list does not align with the map value list");
    }

    @Test
    void testAMapWithANULLKeyOrEntryIsAnError() {
        for (final var sql : List.of("SELECT MAP([1, NULL], ['a', 'b'])",
                "SELECT map_from_entries([{'k': NULL, 'v': 'a'}])",
                "SELECT map_from_entries([{'k': 1, 'v': 'a'}, NULL])")) {
            fails(sql, Kind.INVALID, "Map keys can not be NULL");
        }
    }

    @Test
    void testAMapWithAKeyGivenTwiceIsAnError() {
        for (final var sql : List.of("SELECT MAP([1, 1], ['a', 'b'])", "SELECT MAP([[1], [1]], [1, 2])",
                "SELECT map_from_entries([{'k': 1, 'v': 'a'}, {'k': 1, 'v': 'b'}])")) {
            fails(sql, Kind.INVALID, "Map keys must be unique");
        }
    }

    @Test
    void testABuilderOfArgumentsOfNoMapIsNoFunction() {
        fails("SELECT MAP([1])", Kind.INVALID, "No function matches map(list(int32))");
        fails("SELECT MAP(1, 2)", Kind.INVALID, "No function matches map(int32, int32)");
        fails("SELECT map_from_entries([{'k': 1}])", Kind.INVALID,
                "No function matches map_from_entries(list(struct(k int32)))");
        fails("SELECT map_from_entries({'k': 1, 'v': 2})", Kind.INVALID,
                "No function matches map_from_entries(struct(k int32, v int32))");
        fails("SELECT map_from_entries([{'a': 1, 'b': 'a', 'c': 3}])", Kind.INVALID,
                "No function matches map_from_entries(list(struct(a int32, b string, c int32)))");
        fails("SELECT struct_pack(a := 1, A := 2)", Kind.INVALID, "Duplicate struct entry name \"A\"");
        fails("SELECT struct_pack(1)", Kind.INVALID, "Need named argument for struct pack, e.g. STRUCT_PACK(a := b)");
    }
}
