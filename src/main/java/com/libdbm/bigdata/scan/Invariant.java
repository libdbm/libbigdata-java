package com.libdbm.bigdata.scan;

import java.util.Objects;

/**
 * A column-level constraint, such as a Delta {@code delta.invariants} entry: a SQL boolean expression every row of
 * the table must satisfy.
 *
 * @param column    the field whose metadata declared it, for messages; the predicate may read any column
 * @param predicate the SQL boolean expression, such as {@code id > 0}
 */
public record Invariant(String column, String predicate) {

    /**
     * Throws {@link NullPointerException} for a null column or predicate.
     *
     * @param column    the field that declared it
     * @param predicate the SQL boolean expression
     */
    public Invariant {
        Objects.requireNonNull(column, "column");
        Objects.requireNonNull(predicate, "predicate");
    }
}
