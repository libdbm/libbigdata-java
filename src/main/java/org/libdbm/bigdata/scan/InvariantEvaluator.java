package org.libdbm.bigdata.scan;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.core.Table;

/**
 * Evaluates an {@link Invariant} against data on its way into a table. It is a boundary rather than a direct call
 * because evaluating SQL needs the query engine, which sits above the formats; the SQL engine implements it, and a
 * writer without one rejects a table that declares invariants rather than leave them unenforced.
 */
@FunctionalInterface
public interface InvariantEvaluator {

    /**
     * How many rows of {@code table} violate {@code predicate}. SQL {@code CHECK} semantics under three-valued logic:
     * a row violates only when the predicate is FALSE; NULL is unknown, not a violation.
     *
     * @param table     the rows on their way in
     * @param predicate the SQL boolean expression
     * @return the number of violating rows, or an Err of kind INVALID when the predicate cannot be evaluated
     */
    Result<Long, ErrorDetails> violations(Table table, String predicate);
}
