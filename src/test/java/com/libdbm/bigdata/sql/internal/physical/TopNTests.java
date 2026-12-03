package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalLiteralExpression;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The top-N against the full sort: 3000 rows in batches of 256, where v and s repeat (ties) and hold nulls and id is
 * unique, so comparing ids checks the exact order ties come out in.
 */
class TopNTests {

    private static final Table TABLE = table();
    private static final Map<String, List<PhysicalSort.Key>> ORDERS = Map.of(
            "v", List.of(key("v", true, false)),
            "v desc nulls first", List.of(key("v", false, true)),
            "s, v desc", List.of(key("s", true, false), key("v", false, false)),
            "d desc", List.of(key("d", false, false)),
            // The input is in id order, so every row beats the last.
            "id desc (reversed input)", List.of(key("id", false, false)),
            "all equal", List.of(new PhysicalSort.Key(new PhysicalLiteralExpression(1L, DataType.INT64),
                    true, false)));

    private static Table table() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 3000; i++) {
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("v", i % 11 == 0 ? null : (long) ((i * 7919) % 37));
            row.put("s", i % 13 == 0 ? null : "s" + (i * 31) % 29);
            row.put("d", i % 17 == 0 ? null : ((i * 13) % 101) / 4.0);
            rows.add(row);
        }
        return ok(Table.rows("t", rows));
    }

    private static PhysicalTableScan scan() {
        return new PhysicalTableScan("t", TABLE, null, null, 256);
    }

    private static PhysicalColumnExpression column(final String name) {
        return new PhysicalColumnExpression(name, TABLE.schema().field(name).orElseThrow().type(), null);
    }

    private static PhysicalSort.Key key(final String name, final boolean ascending, final boolean nullsFirst) {
        return new PhysicalSort.Key(column(name), ascending, nullsFirst);
    }

    static Stream<Arguments> grid() {
        return ORDERS.keySet().stream().sorted().flatMap(label -> Stream.of(1, 10, 255, 2999, 5000)
                .map(count -> Arguments.of(label, count)));
    }

    @ParameterizedTest(name = "{0}, {1} rows match the full sort")
    @MethodSource("grid")
    void testRowsMatchTheFullSort(final String label, final int count) {
        final var order = ORDERS.get(label);
        final var top = new PhysicalTopN(scan(), order, count);
        final var full = new PhysicalLimit(new PhysicalSort(scan(), order, EngineOptions.defaults()), (long) count,
                null, null, EngineOptions.defaults());
        assertEquals(SortTests.values(full, "id"), SortTests.values(top, "id"));
    }

    @Test
    void testSQLORDERBYWithLIMITAndOFFSETMatchesTheFullSort() {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            ok(engine.register("t", TABLE));
            final var full = ok(engine.execute("SELECT id FROM t ORDER BY s DESC, d")).column("id").value()
                    .orElseThrow()
                    .values();
            final var page = ok(engine.execute("SELECT id FROM t ORDER BY s DESC, d LIMIT 25 OFFSET 7"));
            assertEquals(full.subList(7, 32), page.column("id").value().orElseThrow().values());
        }
    }
}
