package com.libdbm.bigdata.sql;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Two MAPs of the same entries in another order are two values for every operator, as {@code =} and DuckDB 1.5
 * compare them, in memory and spilled. Ported from Dart's {@code map_order_test.dart}.
 */
class MapOrderTests {

    private static final String MAPS = "(VALUES (MAP {1: 'a', 2: 'b'}), (MAP {2: 'b', 1: 'a'})) q(m)";

    private static Object value(final long threshold, final String sql) {
        try (var engine = JoinTests.correctness(EngineOptions.builder().threshold(threshold).build())) {
            return ok(engine.execute(sql)).rows().getFirst().values().iterator().next();
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1})
    void testEqualityCountsOrder(final long threshold) {
        assertEquals(false, value(threshold, "SELECT MAP {1: 'a', 2: 'b'} = MAP {2: 'b', 1: 'a'}"));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1})
    void testDistinctCountsOrder(final long threshold) {
        assertEquals(2L, value(threshold, "SELECT count(DISTINCT m) FROM " + MAPS));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1})
    void testGroupByCountsOrder(final long threshold) {
        assertEquals(2L, value(threshold, "SELECT count(*) FROM (SELECT m FROM " + MAPS + " GROUP BY m) g"));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1})
    void testJoinCountsOrder(final long threshold) {
        assertEquals(1L, value(threshold, "SELECT count(*) FROM " + MAPS + " JOIN (VALUES (MAP {2: 'b', 1: 'a'})) "
                + "r(n) ON q.m = r.n"));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1})
    void testInCountsOrder(final long threshold) {
        assertEquals(1L,
                value(threshold, "SELECT count(*) FROM " + MAPS + " WHERE m IN (SELECT MAP {2: 'b', 1: 'a'})"));
    }
}
