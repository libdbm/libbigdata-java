package org.libdbm.bigdata.sql.internal;

/**
 * What a stream left open, closed once the stream is unreachable: the action a {@code Cleaner} runs for an engine's
 * or a frame's stream dropped without being closed or drained. It holds the stream's
 * worker and what to close, never the stream, so the stream can be collected. What it closes runs on the worker,
 * after any task given before, on the worker's large stack, as the stream's own close does: closing walks the
 * operator tree as reading it does, and a {@code Cleaner}'s thread has a small stack. Then the worker ends.
 *
 * <p>A stream closed normally calls {@link #release} first, so its {@code Cleanable.clean()} only ends the worker.
 */
public final class Cleanup implements Runnable {

    private final Worker worker;
    // What to close, or null once closed or released.
    private volatile Runnable open;

    /**
     * What a stream on {@code worker} leaves: nothing yet.
     *
     * @param worker the stream's worker
     */
    public Cleanup(final Worker worker) {
        this.worker = worker;
    }

    /**
     * Hold {@code close}, which closes what the stream has open, in place of what was held. It must not refer to the
     * stream, or the stream is never collected.
     *
     * @param close what closes it
     */
    public void hold(final Runnable close) {
        open = close;
    }

    /**
     * Hold nothing: the stream closed what it had open itself.
     */
    public void release() {
        open = null;
    }

    /**
     * Close what is held on the worker, then end the worker.
     */
    @Override
    public void run() {
        final var held = open;
        open = null;
        if (held != null) {
            worker.submit(held);
        }
        worker.end();
    }
}
