package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.physical.Choice;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A filter under an operator that reads a selection passes the rows it keeps as its input's columns
 * and their indices, not gathered; the operator gathers only the columns it reads. Each query
 * answers as the same operator over a table of the filter's rows built beforehand, in memory and spilled, and no
 * expression sees a row the filter dropped.
 */
class SelectionTests {

    private static final int N = 30_000;

    private static final Schema SCHEMA = new Schema(List.of(Field.of("g", DataType.INT64),
            Field.of("x", DataType.INT64), Field.of("v", DataType.FLOAT64), Field.of("s", DataType.STRING),
            Field.of("w", DataType.STRING)));

    /**
     * Each filter, and the aggregates over its rows.
     */
    private static final List<String> FILTERS = List.of("x <> 0 AND g < 40", "s LIKE 'a%' OR v > 0.9",
            "x IS NULL OR x > 50", "g = 3");

    private static final List<String> AGGREGATES = List.of(
            "SELECT COUNT(*) AS c FROM %s",
            "SELECT g, COUNT(*) AS c, SUM(x) AS sx, AVG(v) AS av, MIN(s) AS ls, MAX(w) AS hw FROM %s GROUP BY g "
                    + "ORDER BY g",
            "SELECT s, SUM(10 / x) AS q, COUNT(DISTINCT g) AS d FROM %s GROUP BY s ORDER BY s",
            "SELECT g, COUNT(*) FILTER (WHERE v > 0.5) AS c, STRING_AGG(s, ',' ORDER BY s, x) AS j FROM %s "
                    + "GROUP BY g ORDER BY g",
            "SELECT g, s, COUNT(*) AS c FROM %s GROUP BY GROUPING SETS ((g), (s), ()) ORDER BY g, s",
            "SELECT SUM(x) AS sx, MAX(v) AS hv FROM %s",
            // Projections: each reads a selection too.
            "SELECT g, 10 / x AS q, s || w AS j, v * 2 AS d FROM %s ORDER BY g, q, j, d",
            "SELECT 1 AS one, UPPER(s) AS u FROM %s ORDER BY u");
    @TempDir
    Path directory;

    private static Table table() {
        final var random = new Random(41);
        final var rows = new ArrayList<Map<String, Object>>(N);
        for (var i = 0; i < N; i++) {
            final var row = new HashMap<String, Object>();
            row.put("g", (long) random.nextInt(60));
            // Zero in a fifth of the rows: SUM(10 / x) divides by it unless the filter's x <> 0 has dropped them.
            row.put("x", random.nextInt(15) == 0 ? null : random.nextInt(5) == 0 ? 0L : (long) random.nextInt(100));
            row.put("v", random.nextDouble());
            row.put("s", random.nextInt(13) == 0 ? null : (char) ('a' + random.nextInt(6)) + "" + random.nextInt(9));
            row.put("w", "w" + random.nextInt(500));
            rows.add(row);
        }
        return ok(Table.rows("t", rows, SCHEMA));
    }

    @Test
    void testAnAggregateOverAFiltersSelectionAnswersAsOverItsRows() {
        final var table = table();
        final var caps = ScanOptions.builder().maxRows(null).build();
        for (final var spilled : List.of(false, true)) {
            final var options = spilled ? EngineOptions.builder().threshold(4096).directory(directory).build()
                    : EngineOptions.unbounded();
            try (var engine = ok(SQLEngine.open(options))) {
                ok(engine.register("t", table));
                for (final var filter : FILTERS) {
                    // The reference: the filter's rows, as a table of their own.
                    ok(engine.register("r", ok(engine.execute("SELECT * FROM t WHERE " + filter, caps))));
                    for (final var aggregate : AGGREGATES) {
                        if (!filter.contains("x <> 0") && aggregate.contains("10 / x")) {
                            continue;
                        }
                        final var sql = aggregate.formatted("t WHERE " + filter);
                        final var out = new ArrayList<Table>();
                        final var seen = Choice.watch(() -> out.add(ok(engine.execute(sql, caps)))).stream()
                                .filter(choice -> choice.operator().equals("filter")).toList();
                        // A rewritten plan (a COUNT(DISTINCT)'s) may hold other filters too.
                        assertTrue(seen.contains(new Choice("filter", true, "passes a selection")), sql + ": " + seen);
                        final var want = ok(engine.execute(aggregate.formatted("r"), caps));
                        assertEquals(want.rows(), out.getFirst().rows(), (spilled ? "spilled: " : "") + sql);
                    }
                }
            }
        }
    }

    @Test
    void testAFilterUnderAnotherOperatorStillGathers() {
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("t", table()));
            // No projection between: the filter is directly under the LIMIT, which reads no selection.
            final var seen = Choice.watch(() -> ok(engine.execute("SELECT * FROM t WHERE g < 3 LIMIT 5")))
                    .stream().filter(choice -> choice.operator().equals("filter")).toList();
            assertTrue(seen.stream().noneMatch(Choice::typed), seen.toString());
        }
    }
}
