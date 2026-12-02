package com.libdbm.bigdata.scan.internal;

import com.libdbm.bigdata.storage.Input;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A {@code Context} value asking a file format's scan to keep the file its schema read opened
 * for its first read, so a caller that asks for a file's schema and then reads it opens the file once. The scan
 * registers each input it keeps here and takes it back when a read uses it, which closes it; the caller closes this
 * when it is done with the scans, which closes every input no read took, so a file whose schema was read and that was
 * never read is closed too. Safe to use from several threads. Users: the dataset reader's eager read, which reads
 * each file just after its schema, and the Parquet scan; the dataset's stream holds no input.
 */
public final class Held implements AutoCloseable {

    private final Set<Input> inputs = ConcurrentHashMap.newKeySet();

    /**
     * A record of no input kept.
     */
    public Held() {
    }

    /**
     * Keeps {@code input}, open, until a read takes it or this is closed.
     *
     * @param input the open file a schema read opened
     */
    public void hold(final Input input) {
        inputs.add(input);
    }

    /**
     * Takes {@code input} back for a read, which closes it.
     *
     * @param input an input {@link #hold} kept
     */
    public void release(final Input input) {
        inputs.remove(input);
    }

    /**
     * How many inputs are kept open.
     *
     * @return the count
     */
    public int size() {
        return inputs.size();
    }

    /**
     * Closes every input kept and not taken back.
     */
    @Override
    public void close() {
        for (final var input : inputs) {
            if (inputs.remove(input)) {
                input.close();
            }
        }
    }
}
