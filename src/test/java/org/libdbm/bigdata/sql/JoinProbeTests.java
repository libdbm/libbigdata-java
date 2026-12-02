package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.libdbm.bigdata.core.Table;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * The pairs of a probe batch are those of the row-by-row probe, through a batch of pairs that fills and resumes
 * mid-row, for one integer key with no NULL and for other keys, whichever side builds.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class JoinProbeTests {

    private SQLEngine engine;

    /**
     * The pairs of {@code l JOIN r ON l.k = r.k} (and {@code l.s = r.s} when {@code text}), worked out directly.
     */
    private static List<String> expected(final List<Map<String, Object>> left, final List<Map<String, Object>> right,
                                         final boolean text) {
        final var out = new ArrayList<String>();
        for (final var a : left) {
            for (final var b : right) {
                if (a.get("k") != null && a.get("k").equals(b.get("k"))
                        && (!text || a.get("s") != null && a.get("s").equals(b.get("s")))) {
                    out.add(a.get("id") + ":" + b.get("id"));
                }
            }
        }
        return out.stream().sorted().toList();
    }

    private static Map<String, Object> row(final long id, final Long key, final String text) {
        final var row = new HashMap<String, Object>();
        row.put("id", id);
        row.put("k", key);
        row.put("s", text);
        return row;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.unbounded()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<String> joined(final String sql) {
        final var table = ok(engine.execute(sql));
        final var out = new ArrayList<String>();
        for (var k = 0; k < table.size(); k++) {
            out.add(table.column(0).value(k) + ":" + table.column(1).value(k));
        }
        return out.stream().sorted().toList();
    }

    @ParameterizedTest(name = "one integer key, {0}, many matches a row")
    @CsvSource({"no NULL, false", "NULLs, true"})
    void testOneIntegerKeyLabelManyMatchesARow(final String label, final boolean nulls) {
        // 3 probe rows of key 1 against 5,000 build rows of key 1: pairs past one batch for each probe row.
        final var left = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 40; i++) {
            left.add(row(i, nulls && i % 7 == 0 ? null : (long) (i % 13), "x" + i % 3));
        }
        final var right = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 6000; i++) {
            right.add(row(i, nulls && i % 11 == 0 ? null : (long) (i % 2), "x" + i % 3));
        }
        ok(engine.register("l", ok(Table.rows("l", left))));
        ok(engine.register("r", ok(Table.rows("r", right))));
        for (final var text : List.of(false, true)) {
            final var on = text ? "l.k = r.k AND l.s = r.s" : "l.k = r.k";
            assertEquals(expected(left, right, text), joined("SELECT l.id AS a, r.id AS b FROM l JOIN r ON " + on),
                    on);
            // The build side is the left one when the right is larger.
            assertEquals(expected(left, right, text), joined("SELECT l.id AS a, r.id AS b FROM r JOIN l ON " + on),
                    on);
        }
    }
}
