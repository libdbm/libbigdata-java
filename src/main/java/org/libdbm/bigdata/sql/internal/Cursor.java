package org.libdbm.bigdata.sql.internal;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;

import java.util.Objects;
import java.util.Optional;

/**
 * The open operators of one plan, each batch read and the operators closed under the spill session and memory
 * budget they were opened under ({@link Runner.Scope#current}): the one path of a query's batches, for
 * {@code SQLEngine}'s execute and stream and a DataFrame's. A stream reads its batches outside that scope, so an
 * operator built as it is read still spills under it. Not safe for use from several threads at once.
 *
 * @param scope    the session and budget the operators were opened under
 * @param operator the open operators
 */
public record Cursor(Runner.Scope scope, Operator operator) implements AutoCloseable {

    /**
     * Open {@code plan}'s operators under the session and budget in force.
     *
     * @param plan the plan
     * @return the open operators, which the caller closes
     */
    public static Cursor open(final PhysicalPlan plan) {
        Objects.requireNonNull(plan, "plan");
        final var scope = Runner.Scope.current();
        return new Cursor(scope, plan.execute());
    }

    /**
     * The next batch, read under the scope the operators were opened under.
     *
     * @return the batch, empty once the operators are exhausted, or the operators' Err
     */
    public Result<Optional<Batch>, ErrorDetails> next() {
        return scope.run(operator::next);
    }

    /**
     * Close the operators under the scope they were opened under.
     */
    @Override
    public void close() {
        scope.run(() -> {
            operator.close();
            return null;
        });
    }
}
