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
     * Which pages hold a row of these ranges, the pages and the ranges walked together: page {@code i} holds the rows
     * from {@code firsts[i]} to the next page's first, or to {@code rows} for the last.
     *
     * @param firsts each page's first row, ascending
     * @param rows   the group's rows
     * @return for each page, whether it holds a row of these ranges
     */
    boolean[] pages(final long[] firsts, final long rows) {
        final var held = new boolean[firsts.length];
        var at = 0;
        for (var i = 0; i < firsts.length; i++) {
            final var to = i + 1 < firsts.length ? firsts[i + 1] : rows;
            while (at < starts.length && ends[at] <= firsts[i]) {
                at++;
            }
            held[i] = at < starts.length && starts[at] < to;
        }
        return held;
    }

    /**
     * Ranges added in ascending order, a range that meets or overlaps the last joined to it.
     */
    static final class Builder {

        private long[] starts = new long[8];
        private long[] ends = new long[8];
        private int count;

        /**
         * Adds the rows from {@code from} to {@code to}, which start at or after the last range's start.
         *
         * @param from the first row
         * @param to   the row after the last
         */
        void add(final long from, final long to) {
            if (count > 0 && from <= ends[count - 1]) {
                ends[count - 1] = Math.max(ends[count - 1], to);
                return;
            }
            if (count == starts.length) {
                starts = Arrays.copyOf(starts, count * 2);
                ends = Arrays.copyOf(ends, count * 2);
            }
            starts[count] = from;
            ends[count++] = to;
        }

        /**
         * The ranges added.
         *
         * @return the ranges
         */
        Ranges build() {
            return new Ranges(Arrays.copyOf(starts, count), Arrays.copyOf(ends, count));
        }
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
