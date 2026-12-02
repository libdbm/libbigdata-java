package com.libdbm.bigdata.scan;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * A {@link Context} value holding what formats keep for one caller's later reads, one of each kind: the SQL engine puts
 * a new one in its context when it is opened, so the engine's queries share what a format read and another engine
 * starts empty. A format makes its own kind the first time it asks, so this layer names no format's type. Safe for
 * concurrent use.
 */
public final class Caches {

    private final Map<Class<?>, Object> held = new ConcurrentHashMap<>();

    /**
     * No caches yet.
     */
    public Caches() {
    }

    /**
     * The cache of {@code type}, made by {@code make} the first time it is asked for.
     *
     * @param type the cache's class
     * @param make makes the cache
     * @param <T>  the cache's type
     * @return the cache
     */
    public <T> T get(final Class<T> type, final Supplier<T> make) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(make, "make");
        return type.cast(held.computeIfAbsent(type, ignored -> make.get()));
    }
}
