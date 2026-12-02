package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

/**
 * Values kept by key up to a capacity in bytes, each charged its estimated heap, the least recently used dropped first
 * once more is held: the kernel of the dataset reader's footer cache and the Iceberg metadata cache. A value larger
 * than the capacity is returned but not kept, so a capacity of 0 keeps nothing; a failed load is never kept. Safe for
 * concurrent use, and a load is single flight: a caller missing a key another is loading waits for that load and
 * gets its result, its value, its Err or its throw, rather than loading it again.
 *
 * @param <K> the key type, compared by {@code equals}
 * @param <V> the value type
 */
public final class Memo<K, V> {

    private final long capacity;

    /**
     * In order of use, least recent first.
     */
    private final LinkedHashMap<K, Kept<V>> entries = new LinkedHashMap<>(16, 0.75f, true);

    /**
     * The loads in flight, by key.
     */
    private final Map<K, CompletableFuture<Result<V, ErrorDetails>>> loading = new HashMap<>();

    private long size;

    /**
     * A memo holding at most {@code capacity} bytes.
     *
     * @param capacity the most bytes held, at least 0
     */
    public Memo(final long capacity) {
        this.capacity = capacity;
    }

    /**
     * The result of another caller's load, its throw rethrown.
     */
    private static <V> Result<V, ErrorDetails> await(final CompletableFuture<Result<V, ErrorDetails>> flight) {
        try {
            return flight.join();
        } catch (final CompletionException error) {
            switch (error.getCause()) {
                case RuntimeException runtime -> throw runtime;
                case Error fatal -> throw fatal;
                default -> throw error;
            }
        }
    }

    /**
     * The value kept for {@code key}, which counts as a use of it.
     *
     * @param key the key
     * @return the value, or empty when none is kept
     */
    public synchronized Optional<V> find(final K key) {
        final var kept = entries.get(key);
        return kept == null ? Optional.empty() : Optional.of(kept.value());
    }

    /**
     * The value kept for {@code key}, or else the one {@code load} gives, kept charged {@code charge} of it when it
     * is Ok and fits; while one caller loads a key, another missing it waits for that load. A load that throws
     * rethrows to every caller waiting on it.
     *
     * @param key    the key
     * @param load   the value's load, run outside the memo's lock
     * @param charge a value's estimated heap, in bytes
     * @return the value, or the load's failure
     */
    public Result<V, ErrorDetails> get(final K key, final Supplier<Result<V, ErrorDetails>> load,
                                       final ToLongFunction<V> charge) {
        final var flight = new CompletableFuture<Result<V, ErrorDetails>>();
        final CompletableFuture<Result<V, ErrorDetails>> other;
        synchronized (this) {
            final var kept = entries.get(key);
            if (kept != null) {
                return Result.ok(kept.value());
            }
            other = loading.putIfAbsent(key, flight);
        }
        // Waited for outside the lock, which the load needs to keep its value.
        if (other != null) {
            return await(other);
        }
        try {
            final var loaded = load.get();
            if (loaded instanceof Ok<V, ErrorDetails>(var value)) {
                put(key, value, charge.applyAsLong(value));
            }
            flight.complete(loaded);
            return loaded;
        } catch (final RuntimeException | Error error) {
            flight.completeExceptionally(error);
            throw error;
        } finally {
            synchronized (this) {
                loading.remove(key);
            }
        }
    }

    /**
     * Keeps {@code value} for {@code key}, charged {@code bytes}, replacing any value kept for it and dropping the
     * least recently used values past the capacity; a value larger than the capacity is not kept.
     *
     * @param key   the key
     * @param value the value
     * @param bytes its estimated heap
     */
    public synchronized void put(final K key, final V value, final long bytes) {
        if (bytes > capacity) {
            final var prior = entries.remove(key);
            size -= prior == null ? 0 : prior.size();
            return;
        }
        final var prior = entries.put(key, new Kept<>(value, bytes));
        size += bytes - (prior == null ? 0 : prior.size());
        for (final var iterator = entries.values().iterator(); size > capacity; ) {
            size -= iterator.next().size();
            iterator.remove();
        }
    }

    /**
     * The bytes the kept values are charged.
     *
     * @return the total, at most the capacity
     */
    public synchronized long size() {
        return size;
    }

    private record Kept<V>(V value, long size) {
    }
}
