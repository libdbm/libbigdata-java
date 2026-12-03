package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Roaring;
import com.libdbm.bigdata.scan.internal.Changes;

import java.util.Arrays;

/**
 * A batch of a data file's live rows, with the position in the file of each. A batch the deletion vector deletes no row
 * of keeps no list: its positions are the span from {@code first}, and its rows are the batch itself. A batch it
 * deletes rows of keeps the batch indexes of the rows left. The one place a deletion vector is applied, for the
 * reader's batches and whole reads and for every mutation.
 *
 * @param rows  the live rows
 * @param first the file position of the batch's first row
 * @param kept  the batch indexes of the rows left, ascending, or null when no row of the batch is deleted
 */
public record Live(Table rows, long first, int[] kept) implements Changes.Live {

    /**
     * The rows of {@code batch}, the rows of a data file from position {@code first} on, that {@code deleted} does
     * not mark. Positions added to {@code deleted} after this call are not seen by it, so a caller may grow it as the
     * rows pass.
     *
     * @param batch   the rows read
     * @param deleted the file's deleted row positions
     * @param first   the file position of the batch's first row
     * @return the live rows, the batch itself with a span when none is deleted; no rows when all are
     */
    public static Live of(final Table batch, final Roaring deleted, final long first) {
        if (deleted.isEmpty()) {
            return new Live(batch, first, null);
        }
        final var size = batch.size();
        int[] keep = null;
        var count = 0;
        for (var i = 0; i < size; i++) {
            if (deleted.contains(first + i)) {
                if (keep == null) {
                    // The first deleted row: the rows before it are kept.
                    keep = new int[size];
                    for (var j = 0; j < i; j++) {
                        keep[j] = j;
                    }
                    count = i;
                }
            } else if (keep != null) {
                keep[count++] = i;
            }
        }
        if (keep == null) {
            return new Live(batch, first, null);
        }
        final var kept = Arrays.copyOf(keep, count);
        return new Live(batch.filter(kept), first, kept);
    }

    /**
     * The file position of live row {@code index}.
     *
     * @param index the row, from 0 to {@code rows().size() - 1}
     * @return its position in the file
     */
    @Override
    public long position(final int index) {
        return kept == null ? first + index : first + kept[index];
    }

    /**
     * These rows as {@code table}, a table of the same rows in another shape, with the same positions.
     *
     * @param table the rows reshaped
     * @return the batch
     */
    public Live with(final Table table) {
        return new Live(table, first, kept);
    }
}
