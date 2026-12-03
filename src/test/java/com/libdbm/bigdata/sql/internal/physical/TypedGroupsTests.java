package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * GROUP BY on integer keys and on one text key finds each row's group in a typed
 * table, and COUNT, SUM, AVG and MAX keep their state typed. Every group, NULL keys among them, has the result an
 * exact computation gives, in memory and spilled, with the columns typed and boxed, past the tables' first growth.
 * The rows are drawn from a seeded generator.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class TypedGroupsTests {

    private static final long BIG = Long.MAX_VALUE;

    private static final List<String> WORDS = List.of("a", "é", "😀", "ab", "", "n1", "ß");

    private static final Schema SCHEMA = new Schema(List.of(Field.of("a", DataType.INT64),
            Field.of("b", DataType.INT32), Field.of("s", DataType.STRING), Field.of("v", DataType.INT64),
            Field.of("f", DataType.FLOAT64), Field.of("m", DataType.DECIMAL).withDecimal(9, 2)));

    private static final List<Map<String, Object>> ROWS = rows();

    @TempDir
    Path directory;

    private static List<Map<String, Object>> rows() {
        final var random = new Random(154);
        final var out = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 6000; i++) {
            final var row = new HashMap<String, Object>();
            row.put("a", random.nextInt(11) == 0 ? null : (long) random.nextInt(3000) - 1500);
            row.put("b", random.nextInt(7) == 0 ? null : (long) random.nextInt(3));
            row.put("s", random.nextInt(9) == 0 ? null : WORDS.get(random.nextInt(WORDS.size()))
                    + random.nextInt(900));
            row.put("v", random.nextInt(5) == 0 ? null : BIG - random.nextInt(1000));
            row.put("f", random.nextInt(6) == 0 ? null : random.nextInt(1000) / 8.0);
            row.put("m", BigInteger.valueOf(random.nextInt(100000)));
            out.add(row);
        }
        return out;
    }

    /**
     * A group's name: its key values, NULL apart from any text.
     */
    private static String named(final List<Object> key) {
        return key.stream().map(value -> value == null ? "\u0000" : value.toString())
                .collect(Collectors.joining("\u0001"));
    }

    /**
     * The exact result of each aggregate per group of {@code keys}, by {@link #named}.
     */
    private static Map<String, Map<String, Object>> want(final List<String> keys) {
        final var groups = new LinkedHashMap<String, List<Map<String, Object>>>();
        for (final var row : ROWS) {
            groups.computeIfAbsent(named(keys.stream().map(row::get).toList()), name -> new ArrayList<>()).add(row);
        }
        final var out = new HashMap<String, Map<String, Object>>();
        groups.forEach((name, members) -> {
            final var v = members.stream().map(row -> (Long) row.get("v")).filter(Objects::nonNull).toList();
            final var f = members.stream().map(row -> (Double) row.get("f")).filter(Objects::nonNull).toList();
            final var expected = new HashMap<String, Object>();
            expected.put("c", (long) members.size());
            expected.put("n", (long) f.size());
            expected.put("v", v.isEmpty() ? null : new Decimal(v.stream().map(BigInteger::valueOf)
                    .reduce(BigInteger.ZERO, BigInteger::add), 0));
            final var sum = f.stream().reduce(0.0, Double::sum);
            expected.put("f", f.isEmpty() ? null : sum);
            expected.put("g", f.isEmpty() ? null : sum / f.size());
            expected.put("m", new Decimal(members.stream().map(row -> (BigInteger) row.get("m"))
                    .reduce(BigInteger.ZERO, BigInteger::add), 2));
            expected.put("x", f.stream().max(Double::compare).orElse(null));
            out.put(name, expected);
        });
        return out;
    }

    /**
     * {@code table} with every column as a boxed {@link ListColumn} of its values.
     */
    private static Table boxed(final Table table) {
        final var columns = new ArrayList<Column>();
        for (final var field : table.schema().fields()) {
            columns.add(ok(ListColumn.of(field.name(), field.type(), table.column(field.name()).value().orElseThrow()
                    .values())));
        }
        return ok(Table.of(table.name(), columns, table.schema()));
    }

    static Stream<Arguments> cases() {
        final var out = new ArrayList<Arguments>();
        for (final var boxed : List.of(false, true)) {
            for (final var spill : List.of(0L, 1L)) {
                for (final var keys : List.of(List.of("a"), List.of("b"), List.of("a", "b"), List.of("s"))) {
                    out.add(Arguments.of(String.join(", ", keys) + (boxed ? ", boxed" : "")
                            + (spill > 0 ? ", spilled" : ""), keys, boxed, spill));
                }
            }
        }
        return out.stream();
    }

    @ParameterizedTest(name = "GROUP BY {0}")
    @MethodSource("cases")
    void testGROUPBYKeys(final String label, final List<String> keys, final boolean boxed, final long spill) {
        var table = ok(Table.rows("t", ROWS, SCHEMA));
        if (boxed) {
            table = boxed(table);
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(spill).directory(directory)
                .build()))) {
            ok(engine.register("t", table));
            final var list = String.join(", ", keys);
            final var result = ok(engine.execute("SELECT " + list + ", COUNT(*) AS c, COUNT(f) AS n, SUM(v) AS v, "
                    + "SUM(f) AS f, AVG(f) AS g, SUM(m) AS m, MAX(f) AS x FROM t GROUP BY " + list));
            final var expected = want(keys);
            final var got = result.rows();
            assertEquals(expected.size(), got.size());
            for (final var row : got) {
                final var key = named(keys.stream().map(row::get).toList());
                final var match = expected.get(key);
                assertNotNull(match, key);
                match.forEach((name, value) -> {
                    final var actual = row.get(name);
                    if (value instanceof Double number && actual instanceof Double real) {
                        assertEquals(number, real, 1e-9 * Math.abs(number) + 1e-9, name + " of " + key);
                    } else {
                        assertEquals(value, actual, name + " of " + key);
                    }
                });
            }
            assertEquals(DataType.INT64, result.schema().fields().stream().filter(field -> field.name().equals("c"))
                    .findFirst().orElseThrow().type());
        }
    }
}
