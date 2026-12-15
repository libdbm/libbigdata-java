package com.libdbm.bigdata.sql.parser;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.SequencedMap;

/**
 * A table reference in a {@code FROM} clause.
 */
public sealed interface Relation {

    /**
     * A named table or a quoted file path. A name qualified by {@code main} or {@code memory.main} is the table's own
     * name.
     *
     * @param table   the table's name, or the path
     * @param alias   the alias; null for none
     * @param file    whether {@code table} is a quoted file path
     * @param columns new names for the table's leading columns ({@code FROM t x(p, q)}); empty for none
     */
    record Named(String table, String alias, boolean file, List<String> columns) implements Relation {

        /**
         * Checks the table and copies the columns.
         *
         * @param table   the table's name, or the path
         * @param alias   the alias; null for none
         * @param file    whether {@code table} is a file path
         * @param columns new names for the leading columns
         */
        public Named {
            Objects.requireNonNull(table, "table");
            columns = List.copyOf(columns);
        }
    }

    /**
     * A table followed by joins.
     *
     * @param left  the first table
     * @param joins the joins, in order
     */
    record Joined(Relation left, List<Join> joins) implements Relation {

        /**
         * Checks the first table and copies the joins.
         *
         * @param left  the first table
         * @param joins the joins
         */
        public Joined {
            Objects.requireNonNull(left, "left");
            joins = List.copyOf(joins);
        }
    }

    /**
     * One join.
     *
     * @param type      the kind of join
     * @param right     the table joined
     * @param condition the {@code ON} or {@code USING} condition; null for a cross or natural join
     * @param natural   whether {@code NATURAL}: the join's columns are those the two sides share by name
     */
    record Join(Type type, Relation right, Condition condition, boolean natural) {

        /**
         * Checks the type and table.
         *
         * @param type      the kind of join
         * @param right     the table joined
         * @param condition the condition; null for none
         * @param natural   whether {@code NATURAL}
         */
        public Join {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(right, "right");
        }

        /**
         * The kinds of join; NATURAL is {@link Join#natural}.
         */
        public enum Type {
            /**
             * {@code [INNER] JOIN}.
             */
            INNER,
            /**
             * {@code LEFT [OUTER] JOIN}.
             */
            LEFT,
            /**
             * {@code RIGHT [OUTER] JOIN}.
             */
            RIGHT,
            /**
             * {@code FULL [OUTER] JOIN}.
             */
            FULL,
            /**
             * {@code CROSS JOIN}.
             */
            CROSS,
            /**
             * {@code SEMI JOIN}: each left row with a match, left columns only.
             */
            SEMI,
            /**
             * {@code ANTI JOIN}: each left row with no match, left columns only, as {@code NOT EXISTS}.
             */
            ANTI
        }
    }

    /**
     * A subquery in {@code FROM}.
     *
     * @param select  the subquery
     * @param alias   the alias
     * @param columns new names for the subquery's leading columns ({@code FROM (...) v(p, q)}); empty for none
     * @param lateral whether written {@code LATERAL}, which may read the columns of the FROM entries before it; one
     *                that reads them is lateral without the keyword
     */
    record Derived(Statement.Select select, String alias, List<String> columns, boolean lateral) implements Relation {

        /**
         * Checks the subquery and alias, and copies the columns.
         *
         * @param select  the subquery
         * @param alias   the alias
         * @param columns new names for the leading columns
         * @param lateral whether written LATERAL
         */
        public Derived {
            Objects.requireNonNull(select, "select");
            Objects.requireNonNull(alias, "alias");
            columns = List.copyOf(columns);
        }
    }

    /**
     * {@code VALUES (...), (...)} in {@code FROM}.
     *
     * @param rows    the rows, each a list of expressions
     * @param alias   the alias; null for none
     * @param columns the column names given after the alias; empty for none
     */
    record Values(List<List<Expression>> rows, String alias, List<String> columns) implements Relation {

        /**
         * Copies the rows and columns.
         *
         * @param rows    the rows
         * @param alias   the alias; null for none
         * @param columns the column names
         */
        public Values {
            rows = rows.stream().map(List::copyOf).toList();
            columns = List.copyOf(columns);
        }
    }

    /**
     * A table function call in {@code FROM}: {@code range(3)}, {@code read_csv('a.csv', delim = '|') AS r(x)}. The
     * engine looks the name up and folds the values it takes.
     *
     * @param name      the function's name, in lower case
     * @param arguments the positional arguments, as written
     * @param options   the named options ({@code name = value} or {@code name := value}) by lower-case name, in the
     *                  order written
     * @param key       the catalog key the call's table is registered under, which no quoted path starts with: two
     *                  calls written alike share one. A literal, or a list of them, is keyed by its value, so
     *                  {@code TRUE} and {@code true} are one; any other value by its text
     * @param alias     the alias; null for none
     * @param columns   new names for the leading columns; empty for none
     */
    record Call(String name, List<Expression> arguments, SequencedMap<String, Expression> options, String key,
            String alias, List<String> columns) implements Relation {

        /**
         * Checks the name and key, and copies the arguments, options and columns.
         *
         * @param name      the function's name
         * @param arguments the positional arguments
         * @param options   the named options, in order
         * @param key       the catalog key
         * @param alias     the alias; null for none
         * @param columns   new names for the leading columns
         */
        public Call {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(key, "key");
            arguments = List.copyOf(arguments);
            options = Collections.unmodifiableSequencedMap(new LinkedHashMap<>(options));
            columns = List.copyOf(columns);
        }
    }

    /**
     * A table sampled by {@code TABLESAMPLE} or {@code USING SAMPLE}.
     *
     * @param table   the table sampled
     * @param percent the percentage of its rows kept, from 0 to 100
     */
    record Sampled(Relation table, double percent) implements Relation {

        /**
         * Checks the table.
         *
         * @param table   the table sampled
         * @param percent the percentage kept
         */
        public Sampled {
            Objects.requireNonNull(table, "table");
        }
    }
}
