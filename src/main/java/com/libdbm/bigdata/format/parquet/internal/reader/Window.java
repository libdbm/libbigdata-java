package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.format.parquet.internal.encoding.Decoder;
import com.libdbm.bigdata.format.parquet.internal.encoding.Runs;

import java.util.List;

/**
 * A data page read a window of rows at a time. Its levels and dictionary indices are streams,
 * and its PLAIN values a position, so no buffer is sized by the count the page declares.
 */
final class Window {

    /**
     * The page, its levels left encoded.
     */
    final Decoder.Open page;

    /**
     * The definition levels, or null when every value is present.
     */
    final Runs levels;

    /**
     * The repetition levels of a nested leaf, or null when every one is 0.
     */
    final Runs repetitions;

    /**
     * The dictionary indices of a dictionary-encoded page, or null.
     */
    final Runs indices;

    /**
     * The byte ranges of a PLAIN text page's values, all {@link #located} of them, checked as UTF-8.
     */
    final int[] starts;
    final int[] lengths;
    final int located;

    /**
     * A nested leaf's present values, decoded when the page opened, for an encoding other than a dictionary.
     */
    final List<Object> decoded;

    /**
     * The rows not yet read.
     */
    long left;

    /**
     * The PLAIN value bytes read, for a fixed-width type.
     */
    int offset;

    /**
     * The PLAIN text values, or the {@link #decoded} values, read.
     */
    int value;

    Window(final Decoder.Open page, final Runs indices, final int[] starts, final int[] lengths, final int located,
            final List<Object> decoded) {
        this.page = page;
        this.levels = page.definitions();
        this.repetitions = page.repetitions();
        this.indices = indices;
        this.starts = starts;
        this.lengths = lengths;
        this.located = located;
        this.decoded = decoded;
        this.left = page.values();
    }

    /**
     * A page of fixed-width PLAIN values, or with {@code indices}, of dictionary indices.
     */
    Window(final Decoder.Open page, final Runs indices) {
        this(page, indices, null, null, 0, null);
    }
}
