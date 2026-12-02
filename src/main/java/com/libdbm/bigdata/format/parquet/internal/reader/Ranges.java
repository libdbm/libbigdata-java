package com.libdbm.bigdata.format.parquet.internal.reader;

import java.util.Arrays;

/**
 * Rows of a row group, as sorted, disjoint {@code [start, end)} ranges: the rows a page index leaves a read.
 *
 * @param starts each range's first row
 * @param ends   each range's row after its last
 */
record Ranges(long[] starts, long[] ends) {

    /**
     * Every row of a group of {@code rows}.
     *
     * @param rows the group's rows
     * @return the one range, or none for no rows
     */
    static Ranges all(final long rows) {
        return rows > 0 ? new Ranges(new long[]{0}, new long[]{rows}) : new Ranges(new long[0], new long[0]);
    }

    /**
     * The rows of these ranges and {@code other}'s together.
     *
     * @param other the other ranges
     * @return the union
     */
    Ranges or(final Ranges other) {
        final var count = starts.length + other.starts.length;
        final var from = new long[count];
        final var to = new long[count];
        var i = 0;
        var j = 0;
        var n = 0;
        while (i < starts.length || j < other.starts.length) {
            final var mine = j >= other.starts.length || i < starts.length && starts[i] <= other.starts[j];
            final var start = mine ? starts[i] : other.starts[j];
            final var end = mine ? ends[i++] : other.ends[j++];
            if (n > 0 && start <= to[n - 1]) {
                to[n - 1] = Math.max(to[n - 1], end);
            } else {
                from[n] = start;
                to[n++] = end;
            }
        }
        return new Ranges(Arrays.copyOf(from, n), Arrays.copyOf(to, n));
    }

    /**
     * The rows both these ranges and {@code other} hold.
     *
     * @param other the other ranges
     * @return the intersection
     */
    Ranges and(final Ranges other) {
        final var count = starts.length + other.starts.length;
        final var from = new long[count];
        final var to = new long[count];
        var i = 0;
        var j = 0;
        var n = 0;
        while (i < starts.length && j < other.starts.length) {
            final var start = Math.max(starts[i], other.starts[j]);
            final var end = Math.min(ends[i], other.ends[j]);
            if (start < end) {
                from[n] = start;
                to[n++] = end;
            }
            if (ends[i] < other.ends[j]) {
                i++;
            } else {
                j++;
            }
        }
        return new Ranges(Arrays.copyOf(from, n), Arrays.copyOf(to, n));
    }

    /**
     * Whether any row from {@code from} to {@code to} is in these ranges.
     *
     * @param from the first row
     * @param to   the row after the last
     * @return whether they overlap
     */
    boolean overlaps(final long from, final long to) {
        for (var i = 0; i < starts.length; i++) {
            if (starts[i] < to && from < ends[i]) {
                return true;
            }
        }
        return false;
    }

    /**
     * How many rows the ranges hold.
     *
     * @return the rows
     */
    long count() {
        var total = 0L;
        for (var i = 0; i < starts.length; i++) {
            total += ends[i] - starts[i];
        }
        return total;
    }
}
