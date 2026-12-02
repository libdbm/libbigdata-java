package org.libdbm.bigdata.sql.internal.planner;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

/**
 * The order a run of inner joins is joined in: over the run's leaves (tables, subqueries) and the
 * equalities between them, the join tree whose estimated intermediate rows sum least, never joining two parts no
 * equality connects. Exhaustive (dynamic programming over connected subsets) for up to {@link #EXHAUSTIVE} leaves,
 * greedy beyond: from the smallest leaf, the connected leaf giving the fewest rows next.
 *
 * <p>A part's rows are its leaves' rows times, for each equality within it, one over the greater of its two columns'
 * distinct counts. A column whose distinct count is unknown takes the other column's (the keys of one side contained
 * in the other's), or, both unknown, the smaller leaf's rows (a key of the smaller side).
 */
final class Orders {

    /**
     * The most leaves ordered exhaustively.
     */
    static final int EXHAUSTIVE = 8;

    private Orders() {
    }

    /**
     * The tree with the fewest estimated intermediate rows, or null when the edges leave the leaves unconnected.
     *
     * @param rows  each leaf's estimated rows
     * @param edges the equalities between leaves
     * @return the tree, or null
     */
    static Tree choose(final long[] rows, final List<Edge> edges) {
        final var count = rows.length;
        final var all = (1 << count) - 1;
        if (count < 2 || count > 30 || !connected(all, edges)) {
            return null;
        }
        final var factors = factors(rows, edges);
        return count <= EXHAUSTIVE ? exhaustive(rows, edges, factors) : greedy(rows, edges, factors);
    }

    /**
     * Each edge's factor: one over the greater distinct count of its columns.
     */
    private static double[] factors(final long[] rows, final List<Edge> edges) {
        final var out = new double[edges.size()];
        for (var i = 0; i < out.length; i++) {
            final var edge = edges.get(i);
            final var fallback = Math.max(1, Math.min(rows[edge.a()], rows[edge.b()]));
            final var first = edge.first().orElse(edge.second().orElse(fallback));
            final var second = edge.second().orElse(edge.first().orElse(fallback));
            out[i] = 1.0 / Math.max(1, Math.max(first, second));
        }
        return out;
    }

    /**
     * The estimated rows of the leaves in {@code mask} joined. Each edge's factor is taken as the later of its leaves
     * joins, so a join whose rows a double holds is not first a product of its leaves past it.
     */
    static double size(final int mask, final long[] rows, final List<Edge> edges, final double[] factors) {
        var size = 1.0;
        for (var i = 0; i < rows.length; i++) {
            if ((mask & 1 << i) == 0) {
                continue;
            }
            size *= Math.max(1, rows[i]);
            for (var j = 0; j < edges.size(); j++) {
                final var edge = edges.get(j);
                if (Math.max(edge.a(), edge.b()) == i && (mask & 1 << Math.min(edge.a(), edge.b())) != 0) {
                    size *= factors[j];
                }
            }
        }
        return size;
    }

    /**
     * Whether the leaves in {@code mask} are connected by edges within it.
     */
    static boolean connected(final int mask, final List<Edge> edges) {
        final var first = Integer.lowestOneBit(mask);
        var reached = first;
        var grew = true;
        while (grew) {
            grew = false;
            for (final var edge : edges) {
                final var a = 1 << edge.a();
                final var b = 1 << edge.b();
                if ((mask & a) == 0 || (mask & b) == 0) {
                    continue;
                }
                if ((reached & a) != 0 && (reached & b) == 0 || (reached & b) != 0 && (reached & a) == 0) {
                    reached |= a | b;
                    grew = true;
                }
            }
        }
        return reached == mask;
    }

    /**
     * Whether an edge joins a leaf of {@code a} to one of {@code b}.
     */
    private static boolean joins(final int a, final int b, final List<Edge> edges) {
        for (final var edge : edges) {
            final var x = 1 << edge.a();
            final var y = 1 << edge.b();
            if ((a & x) != 0 && (b & y) != 0 || (a & y) != 0 && (b & x) != 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * The cheapest tree of every connected subset, smallest first: dynamic programming over subsets.
     */
    private static Tree exhaustive(final long[] rows, final List<Edge> edges, final double[] factors) {
        final var all = (1 << rows.length) - 1;
        final var cost = new HashMap<Integer, Double>();
        final Map<Integer, Tree> best = new HashMap<>();
        for (var i = 0; i < rows.length; i++) {
            cost.put(1 << i, 0.0);
            best.put(1 << i, new Leaf(i));
        }
        for (var mask = 1; mask <= all; mask++) {
            if (Integer.bitCount(mask) < 2 || !connected(mask, edges)) {
                continue;
            }
            final var size = size(mask, rows, edges, factors);
            final var low = Integer.lowestOneBit(mask);
            // Each split once: the part holding the lowest leaf, and the rest.
            for (var part = (mask - 1) & mask; part > 0; part = (part - 1) & mask) {
                if ((part & low) == 0) {
                    continue;
                }
                final var rest = mask ^ part;
                if (!best.containsKey(part) || !best.containsKey(rest) || !joins(part, rest, edges)) {
                    continue;
                }
                final var total = cost.get(part) + cost.get(rest) + size;
                if (!cost.containsKey(mask) || total < cost.get(mask)) {
                    cost.put(mask, total);
                    best.put(mask, pair(part, rest, best, rows, edges, factors));
                }
            }
        }
        return best.get(all);
    }

    /**
     * The join of two parts' trees, the larger probing and the smaller building.
     */
    private static Tree pair(final int part, final int rest, final Map<Integer, Tree> best, final long[] rows,
                             final List<Edge> edges, final double[] factors) {
        return size(part, rows, edges, factors) >= size(rest, rows, edges, factors)
                ? new Pair(best.get(part), best.get(rest)) : new Pair(best.get(rest), best.get(part));
    }

    /**
     * From the smallest leaf, the connected leaf that gives the fewest rows next.
     */
    private static Tree greedy(final long[] rows, final List<Edge> edges, final double[] factors) {
        var first = 0;
        for (var i = 1; i < rows.length; i++) {
            if (rows[i] < rows[first]) {
                first = i;
            }
        }
        Tree tree = new Leaf(first);
        var mask = 1 << first;
        final var all = (1 << rows.length) - 1;
        while (mask != all) {
            var next = -1;
            var least = Double.POSITIVE_INFINITY;
            for (var i = 0; i < rows.length; i++) {
                final var bit = 1 << i;
                if ((mask & bit) != 0 || !joins(mask, bit, edges)) {
                    continue;
                }
                final var size = size(mask | bit, rows, edges, factors);
                // The first joinable leaf when no estimate is finite: the leaves are connected, so one joins.
                if (next < 0 || size < least) {
                    least = size;
                    next = i;
                }
            }
            final var leaf = new Leaf(next);
            tree = rows[next] > size(mask, rows, edges, factors) ? new Pair(leaf, tree) : new Pair(tree, leaf);
            mask |= 1 << next;
        }
        return tree;
    }

    /**
     * Whether two trees join the same parts, whichever side each part is on.
     *
     * @param a one tree
     * @param b the other
     * @return whether they are the same but for sides
     */
    static boolean same(final Tree a, final Tree b) {
        return switch (a) {
            case Leaf leaf -> b instanceof Leaf(int index) && leaf.index() == index;
            case Pair(var left, var right) -> b instanceof Pair(var x, var y)
                    && (same(left, x) && same(right, y) || same(left, y) && same(right, x));
        };
    }

    /**
     * A join tree over leaves by their index.
     */
    sealed interface Tree permits Leaf, Pair {

        /**
         * The leaves under this tree, as a bit set.
         *
         * @return the bits
         */
        int mask();
    }

    /**
     * One leaf.
     *
     * @param index its index in the run
     */
    record Leaf(int index) implements Tree {

        @Override
        public int mask() {
            return 1 << index;
        }
    }

    /**
     * A join of two trees: the left probes, the right builds.
     *
     * @param left  the left tree
     * @param right the right tree
     */
    record Pair(Tree left, Tree right) implements Tree {

        @Override
        public int mask() {
            return left.mask() | right.mask();
        }
    }

    /**
     * An equality between columns of two leaves.
     *
     * @param a      one leaf
     * @param b      the other
     * @param first  the distinct values of a's column, or empty
     * @param second the distinct values of b's column, or empty
     */
    record Edge(int a, int b, OptionalLong first, OptionalLong second) {
    }
}
