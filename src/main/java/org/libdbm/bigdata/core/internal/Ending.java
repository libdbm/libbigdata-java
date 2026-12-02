package org.libdbm.bigdata.core.internal;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;

import java.util.Iterator;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * An iterator of results that releases what it reads from once it ends: when it has no next element, or has given an
 * Err, which ends a stream of results. A reader that drains a stream without closing it then holds no open file; the
 * stream's close runs the same release, once.
 *
 * @param <T> the element type
 */
public final class Ending<T> implements Iterator<Result<T, ErrorDetails>> {

    private final Iterator<Result<T, ErrorDetails>> inner;
    private final Runnable release;
    private final AtomicBoolean released = new AtomicBoolean();
    private boolean ended;

    private Ending(final Iterator<Result<T, ErrorDetails>> inner, final Runnable release) {
        this.inner = inner;
        this.release = release;
    }

    /**
     * {@code inner}, running {@code release} once it ends.
     *
     * @param <T>     the element type
     * @param inner   the results
     * @param release what to release; also run by {@link #release()}, at most once in all
     * @return the iterator
     */
    public static <T> Ending<T> of(final Iterator<Result<T, ErrorDetails>> inner, final Runnable release) {
        return new Ending<>(inner, release);
    }

    @Override
    public boolean hasNext() {
        if (ended) {
            return false;
        }
        if (!inner.hasNext()) {
            end();
            return false;
        }
        return true;
    }

    @Override
    public Result<T, ErrorDetails> next() {
        final var value = inner.next();
        if (!value.ok()) {
            end();
        }
        return value;
    }

    /**
     * Runs the release now, if it has not run: for the stream's close.
     */
    public void release() {
        if (released.compareAndSet(false, true)) {
            release.run();
        }
    }

    private void end() {
        ended = true;
        release();
    }
}
