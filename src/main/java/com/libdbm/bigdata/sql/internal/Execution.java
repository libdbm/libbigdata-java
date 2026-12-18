package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.planner.Bodies;

import java.time.Instant;
import java.util.function.Supplier;

/**
 * What one statement runs under, captured once when it is called: its deadline, counted from that call, its start
 * instant, from the options' clock, which every current-time function reads, and the most query bodies its planning
 * may plan. A frame's terminal binds these on its worker for planning, opening and every pull, as a SQL statement
 * does.
 *
 * @param deadline the statement's deadline
 * @param started  the statement's start
 * @param bodies   the most query bodies, or null for no limit
 */
public record Execution(Deadline deadline, Instant started, Long bodies) {

    /**
     * The execution of a statement called now under {@code options}.
     *
     * @param options the settings
     * @return the execution
     */
    public static Execution of(final EngineOptions options) {
        return new Execution(new Deadline(options.timeout()), options.clock().instant(), options.bodies());
    }

    /**
     * Run {@code body} under the deadline and start instant.
     *
     * @param <T>  the body's result type
     * @param body the work
     * @return what {@code body} returns
     */
    public <T> T run(final Supplier<T> body) {
        return deadline.run(() -> Started.run(started, body));
    }

    /**
     * Run {@code body}, which plans, as {@link #run} does, its planning held to the query bodies.
     *
     * @param <T>  the body's result type
     * @param body the planning
     * @return what {@code body} returns
     */
    public <T> T plan(final Supplier<T> body) {
        return run(() -> Bodies.run(bodies, body));
    }
}
