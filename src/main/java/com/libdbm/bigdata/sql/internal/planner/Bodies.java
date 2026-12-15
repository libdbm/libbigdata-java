package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

import java.util.function.Supplier;

/**
 * The query bodies a statement has planned, each SELECT counted each time it is planned, and the most it may plan: a
 * correlated subquery planned again for each level that reads it would otherwise grow without bound. Carried as a
 * {@link ScopedValue} for the statement, so every planner under {@link #run} counts into it. Engine-internal.
 */
public final class Bodies {

    private static final ScopedValue<Bodies> CURRENT = ScopedValue.newInstance();

    private final Long limit;
    private long count;

    private Bodies(final Long limit) {
        this.limit = limit;
    }

    /**
     * Run {@code body} as one statement, its planning held to {@code limit} query bodies.
     *
     * @param <T>   the body's result type
     * @param limit the most bodies, or null for no limit
     * @param body  the statement's work
     * @return what {@code body} returns
     */
    public static <T> T run(final Long limit, final Supplier<T> body) {
        return ScopedValue.where(CURRENT, new Bodies(limit)).call(body::get);
    }

    /**
     * Count one query body planned.
     *
     * @return Ok, or LIMIT {@code The statement plans more than N query bodies} past the statement's limit; Ok
     * outside {@link #run}
     */
    static Result<Void, ErrorDetails> count() {
        if (!CURRENT.isBound()) {
            return Result.ok(null);
        }
        final var bodies = CURRENT.get();
        if (bodies.limit != null && ++bodies.count > bodies.limit) {
            return Result.fail(Kind.LIMIT, "The statement plans more than " + bodies.limit + " query bodies");
        }
        return Result.ok(null);
    }
}
