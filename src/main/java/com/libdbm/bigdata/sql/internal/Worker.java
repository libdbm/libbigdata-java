package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.internal.Counters;

import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A platform thread with a {@link #STACK} stack that runs the tasks given to it in turn, until {@link #end}: the
 * thread of one statement or frame execution, or of one stream, which runs the stream's setup, each of its batches
 * and its close. The thread is a daemon, so it never keeps the JVM running, and it holds no task while it waits, so
 * a stream dropped without being closed or drained can be collected, and its cleaner ends the worker.
 *
 * <p>A thread whose worker has ended waits up to {@link #LINGER} for the next worker, which takes it rather than
 * starting one: starting a platform thread costs about 35 microseconds, most of it in the kernel, which is most of
 * a trivial statement's time. Each worker still has one thread to itself from its start to its end.
 */
public final class Worker {

    /**
     * The stack reserved for the thread. Planning and execution recurse once or a few times per level of the
     * statement's tree, and the parser's limits allow 4096 levels, more than a default stack holds. The size is a
     * reservation of address space, so it costs memory only as deep a statement uses it.
     */
    public static final long STACK = 256L << 20;
    /**
     * How long a thread whose worker has ended waits for the next one before it ends.
     */
    static final Duration LINGER = Duration.ofSeconds(30);
    /**
     * The most threads left waiting for a worker: a thread that would be one more ends at once, so a burst of
     * statements does not leave a thread, and its reserved stack, for each.
     */
    static final int CAP = Math.max(4, Runtime.getRuntime().availableProcessors());
    // Ends the thread once the tasks given before it have run.
    private static final Runnable END = () -> {
    };
    /**
     * The name of a thread waiting for its next worker.
     */
    private static final String WAITING = "libbigdata-idle";
    // The threads waiting for a worker, the most recent first, and how many: the deque's size() is a walk.
    private static final ConcurrentLinkedDeque<Carrier> IDLE = new ConcurrentLinkedDeque<>();
    private static final AtomicInteger PARKED = new AtomicInteger();

    private final BlockingQueue<Runnable> tasks = new LinkedBlockingQueue<>();
    private final Thread thread;

    /**
     * Start the worker, on a waiting thread or a new one.
     *
     * @param name the thread's name
     */
    public Worker(final String name) {
        final var carrier = IDLE.pollFirst();
        if (carrier != null) {
            PARKED.decrementAndGet();
            thread = carrier.thread;
            thread.setName(name);
            carrier.next.add(this);
            return;
        }
        final var fresh = new Carrier();
        thread = Thread.ofPlatform().name(name).daemon(true).stackSize(STACK).unstarted(() -> fresh.run(this));
        fresh.thread = thread;
        thread.start();
    }

    /**
     * The threads waiting for a worker.
     *
     * @return how many
     */
    static int idle() {
        return PARKED.get();
    }

    private static boolean serve(final Runnable task) {
        if (task == END) {
            return false;
        }
        task.run();
        return true;
    }

    /**
     * Run {@code task} once the tasks given before it have run, counting its reads into the caller's
     * {@link Counters}, when it has any.
     *
     * @param task the task
     */
    public void submit(final Runnable task) {
        final var counters = Counters.current();
        tasks.add(counters == null ? task : () -> counters.measure(() -> {
            task.run();
            return null;
        }));
    }

    /**
     * Interrupt the task running now, as its waiting caller was interrupted.
     */
    public void interrupt() {
        thread.interrupt();
    }

    /**
     * End the thread once the tasks given before this call have run.
     */
    public void end() {
        tasks.add(END);
    }

    /**
     * Run the tasks until {@link #end}.
     */
    private void serve() {
        while (true) {
            try {
                // Passed straight on, so no local of this frame keeps the task once it has run.
                if (!serve(tasks.take())) {
                    return;
                }
            } catch (final InterruptedException error) {
                // An interrupt passed on to a task that ended first: it is not meant for the wait.
            }
            // Likewise, an interrupt that arrived as the task ended is not meant for the next one.
            Thread.interrupted();
        }
    }

    /**
     * A thread with a {@link #STACK} stack, serving one worker after another.
     */
    private static final class Carrier {

        // The next worker, given by the constructor that took this carrier from IDLE.
        private final BlockingQueue<Worker> next = new LinkedBlockingQueue<>();
        private Thread thread;

        private void run(final Worker first) {
            var worker = first;
            while (worker != null) {
                worker.serve();
                worker = await();
            }
        }

        /**
         * The next worker, or null once none came within {@link #LINGER}.
         */
        private Worker await() {
            Thread.interrupted();
            if (PARKED.incrementAndGet() > CAP) {
                PARKED.decrementAndGet();
                return null;
            }
            thread.setName(WAITING);
            IDLE.addFirst(this);
            try {
                final var worker = next.poll(LINGER.toNanos(), TimeUnit.NANOSECONDS);
                if (worker != null) {
                    return worker;
                }
            } catch (final InterruptedException error) {
                // Nothing interrupts an idle carrier but the JVM's end: leave the pool, unless taken.
            }
            // Taken as the wait ended, unless still in the pool: then its worker is on the way.
            if (IDLE.remove(this)) {
                PARKED.decrementAndGet();
                return null;
            }
            return taken();
        }

        private Worker taken() {
            while (true) {
                try {
                    return next.take();
                } catch (final InterruptedException error) {
                    // The worker is on the way: wait for it still.
                }
            }
        }
    }
}
