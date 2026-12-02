package org.libdbm.bigdata.sql.internal;

import java.time.Instant;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * The instant the current statement started, carried as a {@link ScopedValue}. Every current-time function of the
 * statement reads it, so all of them, in every row, agree.
 */
public final class Started {

    private static final ScopedValue<Instant> CURRENT = ScopedValue.newInstance();

    private Started() {
    }

    /**
     * The current statement's start.
     *
     * @return the instant, or empty outside a statement
     */
    public static Optional<Instant> current() {
        return CURRENT.isBound() ? Optional.of(CURRENT.get()) : Optional.empty();
    }

    /**
     * Run {@code body} as a statement that started {@code at}.
     *
     * @param <T>  the body's result type
     * @param at   the statement's start
     * @param body the statement's work
     * @return what {@code body} returns
     */
    public static <T> T run(final Instant at, final Supplier<T> body) {
        return ScopedValue.where(CURRENT, at).call(body::get);
    }
}
