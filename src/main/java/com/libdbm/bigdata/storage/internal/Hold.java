package com.libdbm.bigdata.storage.internal;

/**
 * A lock held until it is closed, from any thread. Closing it again does nothing.
 */
public interface Hold extends AutoCloseable {

    /**
     * Releases the lock.
     */
    @Override
    void close();
}
