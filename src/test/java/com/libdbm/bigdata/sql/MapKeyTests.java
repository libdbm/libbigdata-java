package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A MAP key that is a LIST, STRUCT or BLOB is found and kept apart by value, as DuckDB 1.5.5 finds it, in a map a
 * caller builds and one SQL builds, in memory and spilled. Ported from Dart's {@code map_keys_test.dart}, its cases
 * that call no map function.
 */
class MapKeyTests {

    // A MAP field of `key` keys and string values.
    private static Field map(final Field key) {
        return Field.nested("m", DataType.MAP, List.of(Field.nested("entries", DataType.STRUCT, List.of(key
                .withNullable(false), Field.of("value", DataType.STRING))).withNullable(false)));
    }

    private static Map<Object, Object> entries(final Object... pairs) {
        final var out = new LinkedHashMap<Object, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put(pairs[i], pairs[i + 1]);
        }
        return out;
    }

    // An engine spilling past `threshold` bytes (0 never), with `lists`, maps of LIST keys, and `blobs`, of BLOB keys.
    private static SQLEngine engine(final long threshold) {
        final var engine = JoinTests.correctness(EngineOptions.builder().threshold(threshold).build());
        final var lists = map(Field.nested("key", DataType.LIST, List.of(Field.of("item", DataType.INT64))));
        ok(engine.register("lists", ok(Table.of("lists", List.of(ok(ListColumn.of("m", DataType.MAP, List.of(
                entries(List.of(1L, 2L), "a", List.of(3L), "b"), entries(List.of(1L, 2L), "a", List.of(3L), "b"),
                entries(List.of(3L), "c")), true))), new Schema(List.of(lists))))));
        final var blobs = map(Field.of("key", DataType.BINARY));
        ok(engine.register("blobs", ok(Table.of("blobs", List.of(ok(ListColumn.of("m", DataType.MAP, List.of(
                entries(new byte[]{97, 98}, "x")), true))), new Schema(List.of(blobs))))));
        return engine;
    }

    private static List<List<Object>> rows(final SQLEngine engine, final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> (List<Object>) new ArrayList<>(row.values()))
                .toList();
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testAnIndexFindsAListKeyByValue(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(Arrays.asList("a", "b", null), Arrays.asList("a", "b", null), Arrays.asList(null,
                    "c", null)), rows(engine, "SELECT m[[1, 2]], m[[3]], m[[4]] FROM lists"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testABLOBKeyIsFoundByItsBytes(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(List.of("x")), rows(engine, "SELECT m[CAST('ab' AS BLOB)] FROM blobs"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testMapExtractFindsAListKeyByValue(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(List.of(List.of("a"), List.of("b"), List.of()), List.of(List.of("a"), List.of("b"),
                    List.of()), List.of(List.of(), List.of("c"), List.of())), rows(engine,
                            "SELECT map_extract(m, [1, 2]), map_extract(m, [3]), map_extract(m, [4]) FROM lists"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testMapContainsAndElementAtFindAListKeyByValue(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(List.of(true, false, List.of("b")), List.of(true, false, List.of("b")), List.of(false,
                    false, List.of("c"))), rows(engine,
                            "SELECT map_contains(m, [1, 2]), map_contains(m, [4]), "
                                    + "element_at(m, [3]) FROM lists"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testMapExtractFindsABLOBKeyByItsBytes(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(List.of(List.of("x"), true)), rows(engine,
                    "SELECT map_extract(m, CAST('ab' AS BLOB)), map_contains(m, CAST('ab' AS BLOB)) FROM blobs"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testMapAndMapFromEntriesHoldTheirListKeysByValue(final long threshold) {
        try (var engine = engine(threshold)) {
            final var row = rows(engine, "SELECT MAP([[1, 2]], ['a']), map_from_entries([{'k': [3], 'v': 'b'}])")
                    .getFirst();
            assertEquals("a", ((Map<?, ?>) row.getFirst()).get(List.of(1L, 2L)));
            assertEquals("b", ((Map<?, ?>) row.get(1)).get(List.of(3L)));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testAMapSQLBuildsHoldsItsListKeysByValue(final long threshold) {
        try (var engine = engine(threshold)) {
            final var value = (Map<?, ?>) rows(engine, "SELECT MAP {[1, 2]: 'a'} AS m").getFirst().getFirst();
            assertEquals("a", value.get(List.of(1L, 2L)));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testMapsOfEqualListKeysGroupCountAndJoinAsOne(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(List.of(1L), List.of(2L)), rows(engine,
                    "SELECT count(*) AS n FROM lists GROUP BY m ORDER BY n"));
            assertEquals(List.of(List.of(2L)), rows(engine, "SELECT count(DISTINCT m) FROM lists"));
            assertEquals(List.of(List.of(5L)), rows(engine, "SELECT count(*) FROM lists x JOIN lists y ON x.m = y.m"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testMapsOfEqualBLOBKeysGroupAsOne(final long threshold) {
        try (var engine = engine(threshold)) {
            ok(engine.register("pairs", ok(Table.of("pairs", List.of(ok(ListColumn.of("m", DataType.MAP, List.of(
                    entries(new byte[]{1, 2}, "x"), entries(new byte[]{1, 2}, "x")), true))), new Schema(List.of(map(
                            Field.of("key", DataType.BINARY))))))));
            assertEquals(List.of(List.of(1L)), rows(engine, "SELECT count(DISTINCT m) FROM pairs"));
            assertEquals(List.of(List.of(4L)), rows(engine, "SELECT count(*) FROM pairs x JOIN pairs y ON x.m = y.m"));
        }
    }
}
