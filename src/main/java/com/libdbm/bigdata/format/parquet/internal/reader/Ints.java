package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;

import java.util.Arrays;

/**
 * A growable buffer of levels: the repetition and definition levels of a nested column as its pages decode.
 */
final class Ints {

    private int[] data = new int[16];
    private int size;

    /**
     * The number of levels held.
     */
    int size() {
        return size;
    }

    /**
     * The level at {@code index}, below {@link #size}.
     */
    int get(final int index) {
        return data[index];
    }

    /**
     * Appends {@code levels}, or {@code count} copies of {@code missing} when the page has none.
     */
    void add(final int[] levels, final int count, final int missing) {
        final var length = levels == null ? count : levels.length;
        reserve(length);
        if (levels == null) {
            Arrays.fill(data, size, size + length, missing);
        } else {
            System.arraycopy(levels, 0, data, size, length);
        }
        size += length;
    }

    /**
     * Appends one level.
     */
    void add(final int level) {
        reserve(1);
        data[size++] = level;
    }

    /**
     * Lowers every level by {@code amount}.
     */
    void lower(final int amount) {
        for (var i = 0; i < size; i++) {
            data[i] -= amount;
        }
    }

    /**
     * The first {@code count} levels, dropped from the buffer; CORRUPT when fewer are held.
     */
    int[] take(final int count) {
        if (count > size) {
            throw Malformed.corrupt("Parquet levels end after " + size + " of " + count + " values");
        }
        final var out = Arrays.copyOf(data, count);
        System.arraycopy(data, count, data, 0, size - count);
        size -= count;
        return out;
    }

    /**
     * The levels held, as an array.
     */
    int[] array() {
        return Arrays.copyOf(data, size);
    }

    private void reserve(final int count) {
        final var needed = (long) size + count;
        if (needed <= data.length) {
            return;
        }
        final var grown = Math.max(needed, data.length * 2L);
        if (grown > Columns.LONGEST) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Parquet column holds " + needed
                    + " levels, more than a column can hold"));
        }
        data = Arrays.copyOf(data, (int) grown);
    }
}
