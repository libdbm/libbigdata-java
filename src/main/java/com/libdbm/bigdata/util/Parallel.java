package com.libdbm.bigdata.util;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Counters;

import java.lang.ref.Cleaner;
import java.lang.ref.Reference;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * A bounded parallel map and an ordered read-ahead, on virtual threads.
 */
public final class Parallel {

    /**
     * The message of the Err a caller interrupted while it waits for the workers gets.
     */
    private static final String INTERRUPTED = "Interrupted while waiting for a parallel task";

    /**
     * Closes the read-ahead of a stream of {@link #ahead} once no one can reach the stream, shared by every
     * such stream, each registered once.
     */
    private static final Cleaner CLEANER = Cleaner.create();

    private Parallel() {
    }

    /**
     * {@code task} run over {@code items} with at most {@code concurrency} tasks in flight, the results in input
     * order, not completion order. Workers share a cursor over the items; after the first {@link Err} (from a task or
     * from {@code each}) or the first task that throws, no worker pulls another item, and that error is the result or
     * that throw is rethrown once every worker has stopped. {@code each}, when not null, sees each result as it
     * arrives, in completion order and one at a time: one that charges a running budget can return an {@link Err} to
     * stop the run after the tasks already in flight. Each worker counts into the caller's {@link Counters}, when it
     * has any. A caller interrupted while it waits for the workers interrupts them and, once they have stopped, gets
     * an Err of kind TIMEOUT, its interrupt kept.
     *
     * @param <I>         the item type
     * @param <O>         the result type
     * @param items       the items, in order
     * @param task        an item's result
     * @param concurrency the most tasks run at once
     * @param each        sees each result as it arrives, or null
     * @return the results in input order, or the first Err
     */
    public static <I, O> Result<List<O>, ErrorDetails> map(final List<I> items,
            final Function<I, Result<O, ErrorDetails>> task, final int concurrency,
            final Function<O, Result<Void, ErrorDetails>> each) {
        if (items.isEmpty()) {
            return Result.ok(List.of());
        }
        final var workers = Math.clamp(concurrency, 1, items.size());
        final var results = new Object[items.size()];
        final var cursor = new AtomicInteger();
        final var failure = new AtomicReference<Result<?, ErrorDetails>>();
        final var thrown = new AtomicReference<Throwable>();
        final var lock = new Object();
        final Runnable worker = () -> {
            while (failure.get() == null && thrown.get() == null) {
                final var index = cursor.getAndIncrement();
                if (index >= items.size()) {
                    return;
                }
                final Result<O, ErrorDetails> result;
                try {
                    result = task.apply(items.get(index));
                } catch (final RuntimeException | Error error) {
                    thrown.compareAndSet(null, error);
                    return;
                }
                if (!(result instanceof Ok<O, ErrorDetails>(var value))) {
                    failure.compareAndSet(null, result);
                    return;
                }
                results[index] = value;
                if (each != null) {
                    synchronized (lock) {
                        final var charged = each.apply(value);
                        if (!charged.ok()) {
                            failure.compareAndSet(null, charged);
                            return;
                        }
                    }
                }
            }
        };
        if (workers == 1) {
            worker.run();
        } else {
            final var counters = Counters.current();
            final Runnable measured = counters == null ? worker : () -> counters.measure(() -> {
                worker.run();
                return null;
            });
            try (final var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                final var futures = new ArrayList<Future<?>>(workers);
                for (var w = 0; w < workers; w++) {
                    futures.add(executor.submit(measured));
                }
                for (final var future : futures) {
                    if (!join(future)) {
                        failure.compareAndSet(null, Result.fail(Kind.TIMEOUT, INTERRUPTED));
                        futures.forEach(running -> running.cancel(true));
                        break;
                    }
                }
            }
        }
        rethrow(thrown.get());
        final var error = failure.get();
        if (error != null) {
            return error.cast();
        }
        @SuppressWarnings("unchecked")
        final var values = (List<O>) Arrays.asList(results);
        return Result.ok(List.copyOf(values));
    }

    /**
     * The streams {@code task} makes of {@code items}, one after another in input order, as one stream that ends with
     * the first {@link Err} any of them holds. With a {@code concurrency} of 1 each item's stream is read lazily on the
     * caller's thread, one element at a time. Above 1, up to {@code concurrency} items are read ahead at once, each on
     * its own virtual thread, which reads its item's stream into a queue until the stream's end (or its first Err), and
     * closes it. The queues share one budget of {@code concurrency} times {@code bytes} by the elements' {@code
     * weight}: a thread whose queue holds an element waits while the queues together hold the budget, and a thread
     * whose queue is empty never waits, so the first item can always progress. The caller takes the items in order,
     * draining only the first item's queue, so the results keep input order whatever the timing, the items past the
     * first keep reading while the budget allows, and at most {@code concurrency} items are held, with the budget of
     * elements between them, one more queued an item and the one in each thread's hand. Closing the stream stops the
     * read-ahead (an item's thread is interrupted and stops between elements) and returns once every item stream it
     * opened is closed. A caller interrupted while it waits for an element gets an Err of kind TIMEOUT ending the
     * stream, its interrupt kept. Each thread counts into the {@link Counters} the caller had when it made the stream;
     * a task that throws has its throw rethrown to the caller when the caller reaches it. A stream that no one can
     * reach any more, neither it nor an iterator or spliterator taken from it, is closed by a {@link Cleaner} once the
     * collector finds it, so an abandoned stream leaves no thread waiting and no item stream open; the cleaning
     * action holds the read-ahead, never the stream. Close it all the same: until a collection finds it, an abandoned
     * stream keeps its items open.
     *
     * @param <I>         the item type
     * @param <O>         the element type
     * @param items       the items, in order
     * @param task        an item's stream, which the read-ahead closes
     * @param concurrency the most items read at once
     * @param bytes       the elements' weight read ahead for each item read at once, at least 1
     * @param weight      an element's bytes, as its read-ahead queue counts them
     * @return the elements, in input order; close it
     */
    public static <I, O> Stream<Result<O, ErrorDetails>> ahead(final List<I> items,
            final Function<I, Stream<Result<O, ErrorDetails>>> task, final int concurrency, final long bytes,
            final ToLongFunction<O> weight) {
        final Closing<Result<O, ErrorDetails>> iterator = concurrency <= 1 ? new Serial<>(items, task)
                : new Ahead<>(items, task, concurrency, weight, budget(concurrency, bytes));
        final var front = new Front<>(iterator);
        // The cleaner closes an abandoned read-ahead on a thread of its own: closing waits for the read-ahead's
        // threads, and a task that ignores its interrupt would hold up every other cleanup on the cleaner's one
        // thread. A caller's close closes it at once, and waits.
        final var cleanable = CLEANER.register(front, () -> Thread.ofVirtual().start(iterator::close));
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(front, Spliterator.ORDERED), false)
                .onClose(() -> {
                    iterator.close();
                    cleanable.clean();
                });
    }

    /**
     * {@code concurrency} times {@code bytes}, at most {@code Long.MAX_VALUE}.
     */
    private static long budget(final int concurrency, final long bytes) {
        return bytes > Long.MAX_VALUE / concurrency ? Long.MAX_VALUE : concurrency * bytes;
    }

    /**
     * {@code thrown} rethrown as itself, when there is one (a task's programming error).
     */
    private static void rethrow(final Throwable thrown) {
        switch (thrown) {
            case null -> {
            }
            case RuntimeException runtime -> throw runtime;
            case Error fatal -> throw fatal;
            default -> throw new IllegalStateException(thrown);
        }
    }

    /**
     * Wait for {@code future}, false when the caller is interrupted while it waits (its interrupt kept); a task's
     * throw is caught by the workers, so an execution failure is a programming error here, rethrown.
     */
    private static boolean join(final Future<?> future) {
        try {
            future.get();
            return true;
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        } catch (final ExecutionException error) {
            rethrow(error.getCause());
            return true;
        }
    }

    /**
     * The elements of an ordered read, which stops at its first {@link Err} and can be closed.
     */
    private interface Closing<T> extends Iterator<T>, AutoCloseable {

        @Override
        void close();
    }

    /**
     * The iterator a stream of {@link #ahead} reads, which every reference to the stream reaches, and which the
     * {@link #CLEANER} watches: the read-ahead behind it never refers to it, so it is unreachable once its stream is.
     */
    private record Front<T>(Iterator<T> inner) implements Iterator<T> {

        // Reachable until each call returns, so the cleaner cannot close the read-ahead while a call is in it.
        @Override
        public boolean hasNext() {
            try {
                return inner.hasNext();
            } finally {
                Reference.reachabilityFence(this);
            }
        }

        @Override
        public T next() {
            try {
                return inner.next();
            } finally {
                Reference.reachabilityFence(this);
            }
        }
    }

    /**
     * {@link #ahead} with no read-ahead: each item's stream read lazily on the caller's thread.
     */
    private static final class Serial<I, O> implements Closing<Result<O, ErrorDetails>> {

        private final Iterator<I> items;
        private final Function<I, Stream<Result<O, ErrorDetails>>> task;
        private Stream<Result<O, ErrorDetails>> stream;
        private Iterator<Result<O, ErrorDetails>> current = Collections.emptyIterator();
        private boolean done;

        Serial(final List<I> items, final Function<I, Stream<Result<O, ErrorDetails>>> task) {
            this.items = items.iterator();
            this.task = task;
        }

        @Override
        public boolean hasNext() {
            while (!done && !current.hasNext()) {
                release();
                if (!items.hasNext()) {
                    done = true;
                    break;
                }
                stream = task.apply(items.next());
                current = stream.iterator();
            }
            return !done;
        }

        @Override
        public Result<O, ErrorDetails> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            final var result = current.next();
            if (!result.ok()) {
                close();
            }
            return result;
        }

        private void release() {
            if (stream != null) {
                stream.close();
            }
            stream = null;
            current = Collections.emptyIterator();
        }

        @Override
        public void close() {
            release();
            done = true;
        }
    }

    /**
     * One element an item's thread hands over: a result, the throw of a task (a programming error), or, with
     * neither, the end of the item's stream.
     */
    private record Element<O>(Result<O, ErrorDetails> result, Throwable thrown) {
    }

    /**
     * {@link #ahead} reading up to {@code concurrency} items ahead on virtual threads, each into its own queue, the
     * queues sharing one {@link Budget}.
     */
    private static final class Ahead<I, O> implements Closing<Result<O, ErrorDetails>> {

        private final List<I> items;
        private final Function<I, Stream<Result<O, ErrorDetails>>> task;
        private final int concurrency;
        private final ToLongFunction<O> weight;
        private final Counters counters = Counters.current();
        private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        private final ArrayDeque<Slot<O>> pending = new ArrayDeque<>();
        private final Budget budget;
        private Result<O, ErrorDetails> next;
        private int cursor;
        private boolean done;

        Ahead(final List<I> items, final Function<I, Stream<Result<O, ErrorDetails>>> task, final int concurrency,
                final ToLongFunction<O> weight, final long limit) {
            this.items = items;
            this.task = task;
            this.concurrency = concurrency;
            this.weight = weight;
            this.budget = new Budget(limit);
        }

        @Override
        public boolean hasNext() {
            while (!done && next == null) {
                // The item being taken counts toward the bound, so at most concurrency items are held.
                while (pending.size() < concurrency && cursor < items.size()) {
                    final var item = items.get(cursor++);
                    final var slot = new Slot<>(weight, budget);
                    slot.future = executor.submit(() -> {
                        if (counters == null) {
                            drain(item, slot);
                        } else {
                            counters.measure(() -> {
                                drain(item, slot);
                                return null;
                            });
                        }
                    });
                    pending.add(slot);
                }
                if (pending.isEmpty()) {
                    close();
                    break;
                }
                final Element<O> element;
                try {
                    element = pending.getFirst().take();
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                    close();
                    next = Result.fail(Kind.TIMEOUT, INTERRUPTED);
                    break;
                }
                if (element.thrown() != null) {
                    close();
                    rethrow(element.thrown());
                }
                if (element.result() == null) {
                    pending.removeFirst();
                } else {
                    next = element.result();
                }
            }
            return next != null;
        }

        @Override
        public Result<O, ErrorDetails> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            final var result = next;
            next = null;
            if (!result.ok()) {
                close();
            }
            return result;
        }

        /**
         * {@code item}'s stream read into {@code slot}, waiting while it is full, to its end or its first Err, then
         * the end marked, the stream closed; an interrupt (the read-ahead closed) stops it between elements.
         */
        private void drain(final I item, final Slot<O> slot) {
            try {
                try (var stream = task.apply(item)) {
                    for (final var iterator = stream.iterator(); iterator.hasNext();) {
                        final var result = iterator.next();
                        slot.put(new Element<>(result, null));
                        if (!result.ok()) {
                            break;
                        }
                    }
                } catch (final RuntimeException | Error error) {
                    slot.put(new Element<>(null, error));
                    return;
                }
                slot.put(new Element<>(null, null));
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public void close() {
            if (done) {
                return;
            }
            done = true;
            pending.forEach(slot -> slot.future.cancel(true));
            pending.clear();
            // Waits for every thread, so each item stream it opened is closed.
            executor.close();
        }
    }

    /**
     * The bytes the queues of one read-ahead hold together, by their elements' weight, and the most they may hold;
     * its monitor guards every queue that shares it.
     */
    private static final class Budget {

        private final long limit;
        private long bytes;

        Budget(final long limit) {
            this.limit = limit;
        }
    }

    /**
     * An item read ahead: its thread and the queue it fills, which shares its read-ahead's {@link Budget}: an element
     * is added to an empty queue at once, and to any other while the budget is not full.
     */
    private static final class Slot<O> {

        private final ArrayDeque<Element<O>> queue = new ArrayDeque<>();
        private final ToLongFunction<O> weight;
        private final Budget budget;
        private Future<?> future;

        Slot(final ToLongFunction<O> weight, final Budget budget) {
            this.weight = weight;
            this.budget = budget;
        }

        /**
         * Adds {@code element}, waiting while the queue holds one and the budget is full.
         */
        void put(final Element<O> element) throws InterruptedException {
            synchronized (budget) {
                while (!queue.isEmpty() && budget.bytes >= budget.limit) {
                    budget.wait();
                }
                queue.add(element);
                budget.bytes += size(element);
                budget.notifyAll();
            }
        }

        /**
         * The first element, waiting while there is none.
         */
        Element<O> take() throws InterruptedException {
            synchronized (budget) {
                while (queue.isEmpty()) {
                    budget.wait();
                }
                final var element = queue.removeFirst();
                budget.bytes -= size(element);
                budget.notifyAll();
                return element;
            }
        }

        /**
         * {@code element}'s weight: an Ok's value's, 0 for anything else.
         */
        private long size(final Element<O> element) {
            return element.result() instanceof Ok<O, ErrorDetails>(var value) ? weight.applyAsLong(value) : 0;
        }
    }
}
