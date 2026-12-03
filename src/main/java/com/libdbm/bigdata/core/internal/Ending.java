package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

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

    /**
     * The elements {@code source} gives, one a call, until it gives null or throws {@link Malformed}, whose failure
     * is the last result; {@code release} runs once it ends.
     *
     * @param <T>     the element type
     * @param source  the next element, or null at the end; it may throw {@code Malformed}
     * @param release what to release; also run by {@link #release()}, at most once in all
     * @return the iterator
     */
    public static <T> Ending<T> of(final Supplier<T> source, final Runnable release) {
        return new Ending<>(new Iterator<>() {
            private Result<T, ErrorDetails> next;
            private boolean done;

            @Override
            public boolean hasNext() {
                if (next == null && !done) {
                    final var result = Malformed.capture(source);
                    if (result.ok() && result.value() == null) {
                        done = true;
                    } else {
                        next = result;
                    }
                }
                return next != null;
            }

            @Override
            public Result<T, ErrorDetails> next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                final var out = next;
                next = null;
                return out;
            }
        }, release);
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
