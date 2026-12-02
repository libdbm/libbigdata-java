package com.libdbm.bigdata.format.parquet.internal.reader;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The bytes the whole-chunk buffers of a reader's reads may hold at once. A chunk that
 * does not fit is read a page at a time ({@link Pages}), so a wide file does not hold all of its chunks in memory
 * together. A chunk's bytes are taken when it is read whole and given back when it is read to its end or its reader
 * is closed. Safe from several threads at once, as the decode threads of one read share it.
 */
public final class Budget {

    private final AtomicLong left;

    /**
     * A budget of {@code bytes}.
     *
     * @param bytes the most bytes the buffers may hold at once: the page cap
     */
    public Budget(final long bytes) {
        this.left = new AtomicLong(bytes);
    }

    /**
     * Whether {@code size} more bytes fit, taking them when they do.
     *
     * @param size the bytes wanted
     * @return whether they were taken
     */
    boolean take(final long size) {
        while (true) {
            final var current = left.get();
            if (size > current) {
                return false;
            }
            if (left.compareAndSet(current, current - size)) {
                return true;
            }
        }
    }

    /**
     * Gives back {@code size} bytes {@link #take} took.
     *
     * @param size the bytes
     */
    void give(final long size) {
        left.addAndGet(size);
    }
}
