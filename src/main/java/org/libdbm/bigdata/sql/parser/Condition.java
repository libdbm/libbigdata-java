package org.libdbm.bigdata.sql.parser;

import java.util.List;
import java.util.Objects;

/**
 * A join condition.
 */
public sealed interface Condition {

    /**
     * {@code ON expression}.
     *
     * @param expression the condition
     */
    record On(Expression expression) implements Condition {

        /**
         * Checks the condition.
         *
         * @param expression the condition
         */
        public On {
            Objects.requireNonNull(expression, "expression");
        }
    }

    /**
     * {@code USING (a, b)}.
     *
     * @param columns the shared columns
     */
    record Using(List<String> columns) implements Condition {

        /**
         * Copies the columns.
         *
         * @param columns the shared columns
         */
        public Using {
            columns = List.copyOf(columns);
        }
    }
}
