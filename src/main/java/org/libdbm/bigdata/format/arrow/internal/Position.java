package org.libdbm.bigdata.format.arrow.internal;

/**
 * A depth-first position in a record batch's field nodes and buffers. Decoding or skipping a field moves it past every
 * node and buffer of the field's subtree, so the next field starts where this one ends.
 */
public final class Position {

    private int node;
    private int buffer;

    /**
     * A position at the first node and the first buffer.
     */
    public Position() {
    }

    /**
     * The index of the next node.
     *
     * @return the number of nodes passed
     */
    public int node() {
        return node;
    }

    /**
     * The index of the next buffer.
     *
     * @return the number of buffers passed
     */
    public int buffer() {
        return buffer;
    }

    // The next node's index, moving past it.
    int next() {
        return node++;
    }

    // The next buffer's index, moving past count buffers.
    int take(final int count) {
        final var at = buffer;
        buffer += count;
        return at;
    }
}
