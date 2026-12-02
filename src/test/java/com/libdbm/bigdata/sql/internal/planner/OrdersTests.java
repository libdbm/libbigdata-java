package com.libdbm.bigdata.sql.internal.planner;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * The greedy join order over leaves whose estimates overflow a double: a join's size is finite where its rows are,
 * and every leaf is ordered even where every candidate's size is infinite.
 */
class OrdersTests {

    private static final int LEAVES = 20;

    /**
     * A chain of {@link #LEAVES} leaves of {@code rows} each, every edge's columns of {@code distinct} values.
     */
    private static Orders.Tree chain(final long rows, final OptionalLong distinct) {
        final var counts = new long[LEAVES];
        Arrays.fill(counts, rows);
        final var edges = new ArrayList<Orders.Edge>();
        for (var i = 1; i < LEAVES; i++) {
            edges.add(new Orders.Edge(i - 1, i, distinct, distinct));
        }
        return Orders.choose(counts, List.copyOf(edges));
    }

    @Test
    void testHugeLeavesWhoseJoinIsFiniteAreOrdered() {
        // Each join keeps the rows of one leaf, but the leaves' product alone passes Double.MAX_VALUE.
        final var tree = chain(Long.MAX_VALUE, OptionalLong.empty());
        assertNotNull(tree);
        assertEquals((1 << LEAVES) - 1, tree.mask());
    }

    @Test
    void testTheSizeOfAFiniteJoinOfHugeLeavesIsFinite() {
        final var counts = new long[LEAVES];
        Arrays.fill(counts, Long.MAX_VALUE);
        final var edges = new ArrayList<Orders.Edge>();
        final var factors = new double[LEAVES - 1];
        for (var i = 1; i < LEAVES; i++) {
            edges.add(new Orders.Edge(i - 1, i, OptionalLong.empty(), OptionalLong.empty()));
            factors[i - 1] = 1.0 / Long.MAX_VALUE;
        }
        // The factors taken as the leaves join, not after their product has passed Double.MAX_VALUE.
        assertEquals((double) Long.MAX_VALUE, Orders.size((1 << LEAVES) - 1, counts, edges, factors),
                Long.MAX_VALUE * 1e-9);
    }

    @Test
    void testLeavesWhoseJoinIsInfiniteAreOrdered() {
        // One distinct value a key: every join is a product, and every estimate infinite.
        final var tree = chain(Long.MAX_VALUE, OptionalLong.of(1));
        assertNotNull(tree);
        assertEquals((1 << LEAVES) - 1, tree.mask());
    }
}
