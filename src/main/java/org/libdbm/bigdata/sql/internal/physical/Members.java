package org.libdbm.bigdata.sql.internal.physical;

import org.libdbm.bigdata.core.Column;
import org.libdbm.bigdata.core.DataType;
import org.libdbm.bigdata.core.IntegerColumn;
import org.libdbm.bigdata.core.internal.Access;
import org.libdbm.bigdata.core.internal.Internals;

/**
 * The distinct non-NULL values of a build's one integer key, for a semi or anti join's membership test.
 * Keyed by its {@link #domain} (an integer column, or the type a date, timestamp, time or decimal
 * column holds as integers), so a probe of another form is not compared with it. Keys in a narrow range are a bitmap
 * over it, one bit test a probe; others an open-addressed table of their values, placed by {@link Lanes#mix}.
 */
final class Members {

    private static final Access ACCESS = Internals.access();

    private final DataType domain;
    // The least and greatest key and, for a narrow range, the bitmap of the keys from low; null for a hashed table.
    private final long low;
    private final long high;
    private final byte[] bits;
    // The hashed table: each slot's value, whether it is used, and the mask of a slot's index.
    private final long[] slots;
    private final byte[] used;
    private final int mask;

    private Members(final DataType domain, final long low, final long high, final byte[] bits, final long[] slots,
                    final byte[] used, final int mask) {
        this.domain = domain;
        this.low = low;
        this.high = high;
        this.bits = bits;
        this.slots = slots;
        this.used = used;
        this.mask = mask;
    }

    /**
     * {@code column}'s integers, nulls and domain, or null for a column of another form (a float, text or boxed
     * column).
     *
     * @param column the key column
     * @return the view, or null
     */
    static View view(final Column column) {
        // Indexed from 0: a slice's values and bitmap from its first row.
        final var nulls = ACCESS.nulls(column);
        if (column instanceof IntegerColumn integers) {
            return new View(DataType.INT64, Lanes.widened(ACCESS.range(integers)), nulls);
        }
        if (ACCESS.primitive(column)) {
            return new View(column.type(), (long[]) ACCESS.range(column), nulls);
        }
        return null;
    }

    /**
     * The members of {@code view}'s non-NULL values: a bitmap when their span is under the larger of 2^16 and eight
     * times their count, else a hashed table (a span past 2^62 overflows the subtraction, and such keys hash).
     *
     * @param view the build's key column
     * @return the members
     */
    static Members of(final View view) {
        final var values = view.values();
        final var nulls = view.nulls();
        var low = 0L;
        var high = -1L;
        var count = 0;
        for (var i = 0; i < values.length; i++) {
            if (absent(nulls, i)) {
                continue;
            }
            final var value = values[i];
            if (count++ == 0 || value < low) {
                low = value;
            }
            if (count == 1 || value > high) {
                high = value;
            }
        }
        final var span = high - low;
        if (count > 0 && span >= 0 && span < Math.max(1L << 16, 8L * count)) {
            final var bits = new byte[(int) (span >> 3) + 1];
            for (var i = 0; i < values.length; i++) {
                if (absent(nulls, i)) {
                    continue;
                }
                final var at = values[i] - low;
                bits[(int) (at >> 3)] |= (byte) (1 << (at & 7));
            }
            return new Members(view.domain(), low, high, bits, new long[0], new byte[0], 0);
        }
        // Long, and at most 2^30 slots: 2 * count past 2^30 would otherwise wrap and loop for ever.
        var size = 16;
        while (size < 2L * count && size < 1 << 30) {
            size <<= 1;
        }
        final var slots = new long[size];
        final var used = new byte[size];
        final var mask = size - 1;
        for (var i = 0; i < values.length; i++) {
            if (absent(nulls, i)) {
                continue;
            }
            final var value = values[i];
            var slot = (int) (Lanes.mix(value) & mask);
            while (used[slot] == 1 && slots[slot] != value) {
                slot = (slot + 1) & mask;
            }
            used[slot] = 1;
            slots[slot] = value;
        }
        return new Members(view.domain(), 0, -1, null, slots, used, mask);
    }

    /**
     * Whether row {@code i} is NULL in {@code nulls}.
     */
    private static boolean absent(final byte[] nulls, final int i) {
        return nulls != null && (nulls[i >> 3] & (1 << (i & 7))) != 0;
    }

    /**
     * The form of key the members hold.
     *
     * @return {@link DataType#INT64} for integers, else the date, timestamp, time or decimal type
     */
    DataType domain() {
        return domain;
    }

    /**
     * Whether the members are a bitmap over their range, rather than a hashed table.
     *
     * @return whether a bitmap
     */
    boolean dense() {
        return bits != null;
    }

    /**
     * Write into {@code rows} the rows of {@code values} (NULL where {@code absent} marks one) that a semi or anti
     * join keeps: a NULL row when {@code nulls}, any other when its membership is {@code semi}.
     *
     * @param values the probe batch's integers
     * @param absent its null bitmap, or null when no row is NULL
     * @param semi   whether a member is kept (a semi join), else a row that is not one
     * @param nulls  whether a NULL row is kept (NOT EXISTS)
     * @param rows   the rows kept, written here from 0
     * @return the count written
     */
    int select(final long[] values, final byte[] absent, final boolean semi, final boolean nulls, final int[] rows) {
        var count = 0;
        if (bits != null) {
            for (var i = 0; i < values.length; i++) {
                if (absent(absent, i)) {
                    if (nulls) {
                        rows[count++] = i;
                    }
                    continue;
                }
                final var value = values[i];
                final var at = value - low;
                final var found = value >= low && value <= high && (bits[(int) (at >> 3)] & (1 << (at & 7))) != 0;
                if (found == semi) {
                    rows[count++] = i;
                }
            }
            return count;
        }
        for (var i = 0; i < values.length; i++) {
            if (absent(absent, i)) {
                if (nulls) {
                    rows[count++] = i;
                }
                continue;
            }
            final var value = values[i];
            var slot = (int) (Lanes.mix(value) & mask);
            var found = false;
            while (used[slot] == 1) {
                if (slots[slot] == value) {
                    found = true;
                    break;
                }
                slot = (slot + 1) & mask;
            }
            if (found == semi) {
                rows[count++] = i;
            }
        }
        return count;
    }

    /**
     * A key column read as integers: its domain, its values and its null bitmap.
     *
     * @param domain {@link DataType#INT64} for an integer column of any width, else the column's type
     * @param values each row's integer
     * @param nulls  the null bitmap (a set bit is NULL), or null when no row is NULL
     */
    record View(DataType domain, long[] values, byte[] nulls) {
    }
}
