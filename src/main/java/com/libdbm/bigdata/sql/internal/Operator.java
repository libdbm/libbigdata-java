package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;

import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A running physical plan that yields its rows one batch at a time. A caller pulls with {@link #next} until it reads
 * empty or a failure, which ends the stream, and then closes the operator. A failure is an Err or a thrown
 * {@link Malformed}, as everywhere inside the engine; the statement's boundary ({@link Runner#report}) answers for
 * either, and a caller that tests a failure calls through {@link Malformed#caught}.
 *
 * <p>{@link #close} releases what the operator holds (memory reservations, spill files, its inputs). It must be
 * idempotent, safe after a partial read and after an Err, and must not throw.
 */
public interface Operator extends AutoCloseable {

    /**
     * Run every cleanup step even when an earlier one fails, so one failure does not strand the rest (a budget
     * reservation, open spill writers, spill files). After every step has run, the first unchecked exception a step
     * threw is rethrown (a programming error, with any later ones suppressed on it); otherwise the first Err is
     * returned.
     *
     * @param steps the cleanup steps, run in order
     * @return Ok when every step succeeds, otherwise the first step's Err
     */
    static Result<Void, ErrorDetails> release(final List<Supplier<Result<Void, ErrorDetails>>> steps) {
        Result<Void, ErrorDetails> failed = null;
        RuntimeException thrown = null;
        for (final var step : steps) {
            try {
                final var result = step.get();
                if (!result.ok() && failed == null) {
                    failed = result;
                }
            } catch (final RuntimeException error) {
                if (thrown == null) {
                    thrown = error;
                } else {
                    thrown.addSuppressed(error);
                }
            }
        }
        if (thrown != null) {
            throw thrown;
        }
        return failed == null ? Result.ok(null) : failed;
    }

    /**
     * The schema of the batches.
     *
     * @return the schema every batch has
     */
    Schema schema();

    /**
     * The next batch.
     *
     * @return the batch, empty once there are no more, or an Err that ends the stream
     * @throws Malformed a failure that ends the stream, as an Err would
     */
    Result<Optional<Batch>, ErrorDetails> next();

    /**
     * Release what this operator holds; idempotent, and safe at any point of the stream.
     */
    @Override
    void close();

    /**
     * Whether a runtime filter on output {@code column} can still reach a file scan not yet opened below this
     * operator, through operators that pass the column unchanged. None by default.
     *
     * @param column the column's index in {@link #schema}
     * @return whether {@link #narrow} would take one
     */
    default boolean narrows(final int column) {
        return false;
    }

    /**
     * Hands down a runtime filter on output {@code column}: a file scan not yet opened prunes by it, so it may leave
     * out rows whose value it excludes and never more. Nothing by default.
     *
     * @param column    the column's index in {@link #schema}
     * @param narrowing the values the rows that matter hold
     * @return whether a file scan took it
     */
    default boolean narrow(final int column, final Narrowing narrowing) {
        return false;
    }
}
