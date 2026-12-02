package org.libdbm.bigdata.sql.internal.physical;

import java.util.List;

/**
 * A probe batch's keys against a {@link ChainTable}. {@link #fill} writes the pairs a buffer at a time and resumes
 * where it stopped, within a probe row's chain.
 */
final class ChainProbe {

    private final ChainTable table;
    private final List<Lanes.View> views;
    private final long[] hashes;
    // 1 for a row that matches nothing.
    private final byte[] absent;
    // The probe row fill resumes at, and the build row on its chain, or -2 before the row's chain is begun.
    private int row;
    private int at = -2;

    /**
     * The probe of a batch whose lanes are {@code views}.
     *
     * @param table  the build side
     * @param views  the batch's key parts
     * @param hashes each row's hash
     * @param absent 1 for a row that matches nothing
     */
    ChainProbe(final ChainTable table, final List<Lanes.View> views, final long[] hashes, final byte[] absent) {
        this.table = table;
        this.views = views;
        this.hashes = hashes;
        this.absent = absent;
    }

    /**
     * Whether {@link #fill} has given every pair.
     *
     * @return whether every pair is given
     */
    boolean done() {
        return row >= hashes.length;
    }

    /**
     * Write the next pairs, each probe row with the build rows whose key equals its, in row order, into
     * {@code probes} and {@code builds} from {@code start} until they are full or every row is done. A later call
     * resumes where this one stopped. One part with no NULL on either side walks its chains comparing values only.
     *
     * @param probes the probe rows, written here
     * @param builds the build rows, written here
     * @param start  the first index to write
     * @return the new length
     */
    int fill(final int[] probes, final int[] builds, final int start) {
        if (views.size() == 1 && views.getFirst().nulls() == null && table.nulls()[0] == null) {
            return one(table.values()[0], views.getFirst().values(), probes, builds, start);
        }
        final var capacity = probes.length;
        final var n = hashes.length;
        final var heads = table.heads();
        final var next = table.next();
        final var mask = heads.length - 1;
        var count = start;
        var i = row;
        var j = at;
        while (i < n) {
            if (j == -2) {
                if (absent[i] == 1) {
                    i++;
                    continue;
                }
                j = heads[(int) (hashes[i] & mask)];
            }
            for (; j >= 0; j = next[j]) {
                if (!equal(i, j)) {
                    continue;
                }
                if (count == capacity) {
                    row = i;
                    at = j;
                    return count;
                }
                probes[count] = i;
                builds[count++] = j;
            }
            i++;
            j = -2;
        }
        row = i;
        at = -2;
        return count;
    }

    /**
     * {@link #fill} for one part with no NULL on either side: the chains walked comparing values only.
     */
    private int one(final long[] keys, final long[] lane, final int[] probes, final int[] builds, final int start) {
        final var capacity = probes.length;
        final var n = hashes.length;
        final var heads = table.heads();
        final var next = table.next();
        final var mask = heads.length - 1;
        var count = start;
        var i = row;
        var j = at;
        while (i < n) {
            if (j == -2) {
                if (absent[i] == 1) {
                    i++;
                    continue;
                }
                j = heads[(int) (hashes[i] & mask)];
            }
            final var value = lane[i];
            for (; j >= 0; j = next[j]) {
                if (keys[j] != value) {
                    continue;
                }
                if (count == capacity) {
                    row = i;
                    at = j;
                    return count;
                }
                probes[count] = i;
                builds[count++] = j;
            }
            i++;
            j = -2;
        }
        row = i;
        at = -2;
        return count;
    }

    /**
     * Whether probe row {@code i}'s key equals build row {@code j}'s: a NULL part (null-safe) equals only a NULL.
     */
    private boolean equal(final int i, final int j) {
        if (table.hashes()[j] != hashes[i]) {
            return false;
        }
        for (var k = 0; k < views.size(); k++) {
            final var view = views.get(k);
            final var built = table.nulls()[k];
            final var left = view.empty(i);
            final var right = built != null && (built[j >> 3] & (1 << (j & 7))) != 0;
            if (left || right) {
                if (left != right) {
                    return false;
                }
            } else if (view.values()[i] != table.values()[k][j]) {
                return false;
            }
        }
        return true;
    }
}
