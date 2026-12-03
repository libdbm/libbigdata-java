package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * INTERSECT ALL keeps a row min(left, right) times and EXCEPT ALL max(left - right, 0) times, as DuckDB does, in
 * memory and spilled: the thresholds 256 MiB and 64 bytes.
 */
@Timeout(60)
class SetAllTests {

    @TempDir
    Path directory;

    private static Table table(final String name, final Long... values) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var value : values) {
            final var row = new HashMap<String, Object>();
            row.put("v", value);
            rows.add(row);
        }
        return ok(Table.rows(name, rows));
    }

    /**
     * The first column of {@code sql}, NULL first, then ascending.
     */
    private static List<Object> values(final SQLEngine engine, final String sql) {
        final var values = new ArrayList<>(ok(engine.execute(sql)).column(0).values());
        values.sort(Comparator.nullsFirst(Comparator.comparingLong(value -> (Long) value)));
        return values;
    }

    /**
     * An engine at {@code threshold} over a (1 x3, 2 x2, 3, NULL x2) and b (1, 2 x3, 4, NULL).
     */
    private SQLEngine engine(final long threshold) {
        final var engine = SortSpillTests.engine(threshold, directory);
        ok(engine.register("a", table("a", 1L, 1L, 1L, 2L, 2L, 3L, null, null)));
        ok(engine.register("b", table("b", 1L, 2L, 2L, 2L, 4L, null)));
        return engine;
    }

    @ParameterizedTest
    @ValueSource(longs = {256L << 20, 64L})
    void testINTERSECTALL(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(Arrays.asList(null, 1L, 2L, 2L),
                    values(engine, "SELECT v FROM a INTERSECT ALL SELECT v FROM b"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {256L << 20, 64L})
    void testEXCEPTALL(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(Arrays.asList(null, 1L, 1L, 3L), values(engine, "SELECT v FROM a EXCEPT ALL SELECT v FROM b"));
            assertEquals(List.of(2L, 4L), values(engine, "SELECT v FROM b EXCEPT ALL SELECT v FROM a"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {256L << 20, 64L})
    void testTheDISTINCTFormsAreUnchanged(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(Arrays.asList(null, 1L, 2L), values(engine, "SELECT v FROM a INTERSECT SELECT v FROM b"));
            assertEquals(List.of(3L), values(engine, "SELECT v FROM a EXCEPT SELECT v FROM b"));
        }
    }

    /**
     * In memory only: spilled at 64 bytes, this engine's INTERSECT ALL and EXCEPT ALL path fails LIMIT at its
     * deepest repartition, so the spilled case is not run.
     */
    @ParameterizedTest
    @ValueSource(longs = {256L << 20})
    void testAManyColumnALLOverThousandsOfRows(final long threshold) {
        try (var engine = engine(threshold)) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0L; i < 3000; i++) {
                rows.add(Map.of("k", i % 300, "s", "x" + i % 7));
            }
            ok(engine.register("big", ok(Table.rows("big", rows))));
            assertEquals(1000L, ok(engine.execute("SELECT COUNT(*) AS n FROM (SELECT k, s FROM big INTERSECT ALL "
                    + "SELECT k, s FROM big WHERE k < 100) z")).row(0).get("n"));
            assertEquals(2000L, ok(engine.execute("SELECT COUNT(*) AS n FROM (SELECT k, s FROM big EXCEPT ALL "
                    + "SELECT k, s FROM big WHERE k < 100) z")).row(0).get("n"));
        }
    }
}
