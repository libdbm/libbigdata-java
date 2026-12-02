package org.libdbm.bigdata.sql.internal.physical;

import org.libdbm.bigdata.core.Column;
import org.libdbm.bigdata.core.Field;

import java.util.Arrays;
import java.util.List;

/**
 * The rows of a join's build side by key: each row's lanes and hash, its row chained in its bucket in row order, with
 * no row merged with another (a join pairs each probe row with every equal build row). {@link KeyTable}'s lanes and
 * mixer; a NULL in a part {@code skips} marks gives a row no chain, and a text the build never saw matches nothing.
 */
final class ChainTable {

    private final Lanes lanes;
    private final boolean[] skips;
    // Each part's lanes and null bitmap (null when no row is NULL), and each row's hash.
    private final long[][] values;
    private final byte[][] nulls;
    private final long[] hashes;
    // Each bucket's first row, and each row's next row of its bucket, -1 at the end.
    private final int[] heads;
    private final int[] next;

    private ChainTable(final Lanes lanes, final boolean[] skips, final long[][] values, final byte[][] nulls,
                       final long[] hashes, final int[] heads, final int[] next) {
        this.lanes = lanes;
        this.skips = skips;
        this.values = values;
        this.nulls = nulls;
        this.hashes = hashes;
        this.heads = heads;
        this.next = next;
    }

    /**
     * The table of {@code columns}' rows, or null when a part has no lane ({@link KeyTable#joins}) or no lane form.
     *
     * @param columns the build side's key columns, a column per part
     * @param skips   each part whose NULL gives a row no match (a key that is not null-safe)
     * @return the table, or null
     */
    static ChainTable of(final List<Column> columns, final boolean[] skips) {
        for (final var column : columns) {
            if (!KeyTable.joins(column.type(), null)) {
                return null;
            }
        }
        final var lanes = new Lanes(columns.stream().map(column -> Field.of(column.name(), column.type())).toList());
        final var views = lanes.views(columns, true);
        if (views == null) {
            return null;
        }
        final var n = columns.getFirst().size();
        final var absent = new byte[n];
        final var hashes = Lanes.hash(views, n, skips, absent);
        // Long, and at most 2^30 slots: 2 * n past 2^30 would otherwise wrap and loop for ever.
        var size = 16;
        while (size < 2L * n && size < 1 << 30) {
            size <<= 1;
        }
        final var heads = new int[size];
        Arrays.fill(heads, -1);
        final var next = new int[n];
        final var mask = size - 1;
        // Rows added last first, so each chain runs in row order.
        for (var j = n - 1; j >= 0; j--) {
            if (absent[j] == 1) {
                continue;
            }
            final var bucket = (int) (hashes[j] & mask);
            next[j] = heads[bucket];
            heads[bucket] = j;
        }
        final var values = new long[views.size()][];
        final var nulls = new byte[views.size()][];
        for (var k = 0; k < views.size(); k++) {
            values[k] = views.get(k).values();
            nulls[k] = views.get(k).nulls();
        }
        return new ChainTable(lanes, skips.clone(), values, nulls, hashes, heads, next);
    }

    /**
     * The probe of the rows of a batch whose key {@code columns} the table reads, or null when it does not.
     *
     * @param columns the probe batch's key columns, a column per part
     * @return the probe, or null
     */
    ChainProbe probe(final List<Column> columns) {
        final var views = lanes.views(columns, false);
        if (views == null) {
            return null;
        }
        final var n = columns.getFirst().size();
        final var absent = new byte[n];
        final var mixed = Lanes.hash(views, n, skips, absent);
        return new ChainProbe(this, views, mixed, absent);
    }

    /**
     * Each part's lanes, a row each.
     *
     * @return the lanes
     */
    long[][] values() {
        return values;
    }

    /**
     * Each part's null bitmap, null when no row of it is NULL.
     *
     * @return the bitmaps
     */
    byte[][] nulls() {
        return nulls;
    }

    /**
     * Each row's hash.
     *
     * @return the hashes
     */
    long[] hashes() {
        return hashes;
    }

    /**
     * Each bucket's first row, -1 for none.
     *
     * @return the heads
     */
    int[] heads() {
        return heads;
    }

    /**
     * Each row's next row of its bucket, -1 at the end.
     *
     * @return the links
     */
    int[] next() {
        return next;
    }
}
