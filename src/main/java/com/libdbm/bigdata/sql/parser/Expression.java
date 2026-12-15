package com.libdbm.bigdata.sql.parser;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * A SQL expression. The nodes are records, matched with {@code switch}; there is no visitor.
 */
public sealed interface Expression {

    /**
     * The internal function {@code x[i]} is a call of, of x and i.
     */
    String ELEMENT = "[i]";
    /**
     * The internal function {@code x[a:b]} and {@code x[a:b:s]} are calls of, of x, the bounds, the step when written,
     * and whether each bound was omitted.
     */
    String SLICE = "[:]";
    /**
     * The internal function {@code x.k} is a call of, of x and the name k.
     */
    String MEMBER = ".";
    /**
     * The internal function {@code (x).k} is a call of: {@link #MEMBER} of a value written in parentheses, which its
     * column's name keeps.
     */
    String ENCLOSED = "().";

    /**
     * A column reference.
     *
     * @param table  the qualifying table or alias; null when unqualified
     * @param name   the column
     * @param quoted whether the column was written quoted ({@code "Name"}), so it matches a stored name exactly; an
     *               unquoted one, and its table, match regardless of case
     */
    record Column(String table, String name, boolean quoted) implements Expression {

        /**
         * Checks the name.
         *
         * @param table  the qualifying table or alias; null when unqualified
         * @param name   the column
         * @param quoted whether the column was written quoted
         */
        public Column {
            Objects.requireNonNull(name, "name");
        }
    }

    /**
     * A literal value. The value is null, a {@link Boolean}, a {@link Long}, a {@link Double}, a {@link String} or an
     * interval ({@code core.Interval}). A decimal literal is a {@link Cast} of its text instead; a whole one of more
     * than 38 digits is a {@code BigInteger}, read as an exact decimal.
     *
     * @param value the value; null for SQL NULL
     */
    record Literal(Object value) implements Expression {
    }

    /**
     * A statement parameter: {@code $n} ({@code number}, from 1), or {@code ?}, numbered among the others by the
     * {@code position} in the text it was written at. Its value is bound when the statement runs, never written into
     * its text.
     *
     * @param number   the number of a {@code $n}; null for {@code ?}
     * @param position where in the statement's text it was written
     */
    record Parameter(Long number, int position) implements Expression {
    }

    /**
     * A binary operator applied to two operands.
     *
     * @param left     the left operand
     * @param operator the operator
     * @param right    the right operand
     */
    record Binary(Expression left, Operator operator, Expression right) implements Expression {

        /**
         * Checks the components.
         *
         * @param left     the left operand
         * @param operator the operator
         * @param right    the right operand
         */
        public Binary {
            Objects.requireNonNull(left, "left");
            Objects.requireNonNull(operator, "operator");
            Objects.requireNonNull(right, "right");
        }

        /**
         * The binary operators the grammar builds, each with its SQL text.
         */
        public enum Operator {
            /**
             * {@code OR}.
             */
            OR("OR"),
            /**
             * {@code AND}.
             */
            AND("AND"),
            /**
             * {@code =}, also written {@code ==}.
             */
            EQUAL("="),
            /**
             * {@code <>}, also written {@code !=}.
             */
            UNEQUAL("<>"),
            /**
             * {@code <}.
             */
            LESS("<"),
            /**
             * {@code <=}.
             */
            LESSEQUAL("<="),
            /**
             * {@code >}.
             */
            GREATER(">"),
            /**
             * {@code >=}.
             */
            GREATEREQUAL(">="),
            /**
             * {@code LIKE}.
             */
            LIKE("LIKE"),
            /**
             * {@code NOT LIKE}.
             */
            UNLIKE("NOT LIKE"),
            /**
             * {@code IS}.
             */
            IS("IS"),
            /**
             * {@code IS NOT}.
             */
            ISNOT("IS NOT"),
            /**
             * {@code IS DISTINCT FROM}: unequal, with NULL a value equal only to itself.
             */
            DISTINCT("IS DISTINCT FROM"),
            /**
             * {@code IS NOT DISTINCT FROM}: equal, with NULL a value equal only to itself.
             */
            NOTDISTINCT("IS NOT DISTINCT FROM"),
            /**
             * {@code +}.
             */
            PLUS("+"),
            /**
             * {@code -}.
             */
            MINUS("-"),
            /**
             * {@code *}.
             */
            TIMES("*"),
            /**
             * {@code /}.
             */
            DIVIDE("/"),
            /**
             * {@code %}.
             */
            MODULO("%");

            private final String text;

            Operator(final String text) {
                this.text = text;
            }

            /**
             * The operator as SQL writes it.
             *
             * @return the text
             */
            public String text() {
                return text;
            }
        }
    }

    /**
     * A unary operator applied to an operand.
     *
     * @param operator the operator
     * @param operand  the operand
     */
    record Unary(Operator operator, Expression operand) implements Expression {

        /**
         * Checks the components.
         *
         * @param operator the operator
         * @param operand  the operand
         */
        public Unary {
            Objects.requireNonNull(operator, "operator");
            Objects.requireNonNull(operand, "operand");
        }

        /**
         * The unary operators the grammar builds, each with its SQL text.
         */
        public enum Operator {
            /**
             * {@code NOT}.
             */
            NOT("NOT"),
            /**
             * {@code -}.
             */
            MINUS("-"),
            /**
             * {@code +}.
             */
            PLUS("+"),
            /**
             * {@code ~}, bitwise NOT.
             */
            COMPLEMENT("~");

            private final String text;

            Operator(final String text) {
                this.text = text;
            }

            /**
             * The operator as SQL writes it.
             *
             * @return the text
             */
            public String text() {
                return text;
            }
        }
    }

    /**
     * A function call.
     *
     * @param name      the function's name
     * @param arguments the arguments, in order
     * @param distinct  whether {@code DISTINCT} precedes the arguments
     * @param filter    the {@code FILTER (WHERE ...)} condition; null for none
     * @param orders    the {@code ORDER BY} inside the call ({@code STRING_AGG(x, ',' ORDER BY y)}), empty for none
     * @param window    the window of {@code OVER}; null for a call that is no window function
     */
    record Call(String name, List<Expression> arguments, boolean distinct, Expression filter,
            List<Statement.Order> orders, Window window) implements Expression {

        /**
         * Checks the name and copies the arguments and orders.
         *
         * @param name      the function's name
         * @param arguments the arguments
         * @param distinct  whether {@code DISTINCT} precedes the arguments
         * @param filter    the filter condition; null for none
         * @param orders    the ORDER BY inside the call, empty for none
         * @param window    the window; null for none
         */
        public Call {
            Objects.requireNonNull(name, "name");
            arguments = List.copyOf(arguments);
            orders = List.copyOf(orders);
        }

        /**
         * A call with no window.
         *
         * @param name      the function's name
         * @param arguments the arguments
         * @param distinct  whether {@code DISTINCT} precedes the arguments
         * @param filter    the filter condition; null for none
         * @param orders    the ORDER BY inside the call, empty for none
         */
        public Call(final String name, final List<Expression> arguments, final boolean distinct,
                final Expression filter, final List<Statement.Order> orders) {
            this(name, arguments, distinct, filter, orders, null);
        }

        /**
         * A call with no ORDER BY inside it and no window.
         *
         * @param name      the function's name
         * @param arguments the arguments
         * @param distinct  whether {@code DISTINCT} precedes the arguments
         * @param filter    the filter condition; null for none
         */
        public Call(final String name, final List<Expression> arguments, final boolean distinct,
                final Expression filter) {
            this(name, arguments, distinct, filter, List.of(), null);
        }
    }

    /**
     * The window of a call's {@code OVER}: {@code OVER name} or
     * {@code OVER ([name] [PARTITION BY ...] [ORDER BY ...] [frame])}.
     *
     * @param name       the named window it starts with; null for none
     * @param partitions the {@code PARTITION BY} keys, empty for none
     * @param orders     the {@code ORDER BY} keys, empty for none
     * @param frame      the frame; null for the default
     */
    record Window(String name, List<Expression> partitions, List<Statement.Order> orders, Frame frame) {

        /**
         * Copies the keys.
         *
         * @param name       the named window; null for none
         * @param partitions the PARTITION BY keys
         * @param orders     the ORDER BY keys
         * @param frame      the frame; null for the default
         */
        public Window {
            partitions = List.copyOf(partitions);
            orders = List.copyOf(orders);
        }

        /**
         * The expressions of the window, in order: the partition keys, the order keys, then the frame's offsets.
         *
         * @return the expressions, in order
         */
        public List<Expression> expressions() {
            final var out = new ArrayList<Expression>(partitions);
            orders.forEach(order -> out.add(order.expression()));
            if (frame != null && frame.start().offset() != null) {
                out.add(frame.start().offset());
            }
            if (frame != null && frame.end().offset() != null) {
                out.add(frame.end().offset());
            }
            return out;
        }
    }

    /**
     * A window frame: {@code ROWS} or {@code RANGE} from {@code start} to {@code end}.
     *
     * @param rows  true for {@code ROWS}, false for {@code RANGE}
     * @param start where the frame begins
     * @param end   where the frame ends
     */
    record Frame(boolean rows, Bound start, Bound end) {

        /**
         * Checks the bounds.
         *
         * @param rows  true for ROWS
         * @param start the start
         * @param end   the end
         */
        public Frame {
            Objects.requireNonNull(start, "start");
            Objects.requireNonNull(end, "end");
        }
    }

    /**
     * Where a frame begins or ends, with its offset for {@code n PRECEDING} and {@code n FOLLOWING}.
     *
     * @param kind   the kind of bound
     * @param offset the offset; null for a bound without one
     */
    record Bound(Kind kind, Expression offset) {

        /**
         * Checks the kind.
         *
         * @param kind   the kind
         * @param offset the offset, or null
         */
        public Bound {
            Objects.requireNonNull(kind, "kind");
        }

        /**
         * The kinds of bound, in order from the partition's first row to its last.
         */
        public enum Kind {
            /**
             * {@code UNBOUNDED PRECEDING}.
             */
            UNBOUNDED_PRECEDING,
            /**
             * {@code n PRECEDING}.
             */
            PRECEDING,
            /**
             * {@code CURRENT ROW}.
             */
            CURRENT,
            /**
             * {@code n FOLLOWING}.
             */
            FOLLOWING,
            /**
             * {@code UNBOUNDED FOLLOWING}.
             */
            UNBOUNDED_FOLLOWING
        }
    }

    /**
     * A {@code CASE} expression.
     *
     * @param operand   the operand of a simple {@code CASE x WHEN ...}; null for a searched {@code CASE WHEN ...}
     * @param whens     the {@code WHEN} branches, in order
     * @param otherwise the {@code ELSE} result; null for none
     */
    record Case(Expression operand, List<When> whens, Expression otherwise) implements Expression {

        /**
         * Copies the branches.
         *
         * @param operand   the operand; null for a searched {@code CASE}
         * @param whens     the branches
         * @param otherwise the {@code ELSE} result; null for none
         */
        public Case {
            whens = List.copyOf(whens);
        }

        /**
         * One {@code WHEN ... THEN ...} branch.
         *
         * @param condition the condition, or the value compared with the operand
         * @param result    the result
         */
        public record When(Expression condition, Expression result) {

            /**
             * Checks the components.
             *
             * @param condition the condition
             * @param result    the result
             */
            public When {
                Objects.requireNonNull(condition, "condition");
                Objects.requireNonNull(result, "result");
            }
        }
    }

    /**
     * {@code x [NOT] IN (...)}.
     *
     * @param operand the value tested
     * @param values  the listed values; empty for a subquery
     * @param select  the subquery; null for a list
     * @param negated whether {@code NOT} precedes {@code IN}
     */
    record In(Expression operand, List<Expression> values, Statement.Select select, boolean negated)
            implements
                Expression {

        /**
         * Checks the operand and copies the values.
         *
         * @param operand the value tested
         * @param values  the listed values
         * @param select  the subquery; null for a list
         * @param negated whether {@code NOT} precedes {@code IN}
         */
        public In {
            Objects.requireNonNull(operand, "operand");
            values = List.copyOf(values);
        }
    }

    /**
     * {@code [NOT] EXISTS (...)}.
     *
     * @param select  the subquery
     * @param negated whether {@code NOT} precedes {@code EXISTS}
     */
    record Exists(Statement.Select select, boolean negated) implements Expression {

        /**
         * Checks the subquery.
         *
         * @param select  the subquery
         * @param negated whether {@code NOT} precedes {@code EXISTS}
         */
        public Exists {
            Objects.requireNonNull(select, "select");
        }
    }

    /**
     * A scalar subquery.
     *
     * @param select the subquery
     */
    record Subquery(Statement.Select select) implements Expression {

        /**
         * Checks the subquery.
         *
         * @param select the subquery
         */
        public Subquery {
            Objects.requireNonNull(select, "select");
        }
    }

    /**
     * {@code x op ANY (SELECT ...)}, {@code x op SOME (...)} or {@code x op ALL (...)}.
     *
     * @param operand  the value compared
     * @param operator the comparison: {@code =}, {@code <>}, {@code <}, {@code <=}, {@code >} or {@code >=}
     * @param all      whether it is ALL; ANY and SOME are the same
     * @param select   the subquery
     */
    record Quantified(Expression operand, Binary.Operator operator, boolean all, Statement.Select select)
            implements
                Expression {

        /**
         * Checks the components.
         *
         * @param operand  the value compared
         * @param operator the comparison
         * @param all      whether it is ALL
         * @param select   the subquery
         */
        public Quantified {
            Objects.requireNonNull(operand, "operand");
            Objects.requireNonNull(operator, "operator");
            Objects.requireNonNull(select, "select");
        }
    }

    /**
     * A row value, {@code (a, b)}: on the left of IN and in its list, where each position compares with the same
     * position of the other side.
     *
     * @param values the values, two or more
     */
    record Row(List<Expression> values) implements Expression {

        /**
         * Copies the values.
         *
         * @param values the values
         */
        public Row {
            values = List.copyOf(values);
        }
    }

    /**
     * {@code *}.
     */
    record Star() implements Expression {
    }

    /**
     * {@code ALL} in {@code GROUP BY ALL} (every SELECT item without an aggregate that reads a column) and
     * {@code ORDER BY ALL} (every SELECT column, left to right), which the planner expands.
     */
    record All() implements Expression {
    }

    /**
     * {@code t.*}.
     *
     * @param table the table or alias
     */
    record QualifiedStar(String table) implements Expression {

        /**
         * Checks the table.
         *
         * @param table the table or alias
         */
        public QualifiedStar {
            Objects.requireNonNull(table, "table");
        }
    }

    /**
     * A GROUP BY item that groups several ways, as the key lists it stands for. {@code ROLLUP (a, b)} is
     * {@code [[a, b], [a], []]}, {@code CUBE (a, b)} is {@code [[a, b], [a], [b], []]}, {@code GROUPING SETS ((a), ())}
     * is {@code [[a], []]} and {@code ()} is {@code [[]]}.
     *
     * @param sets the key lists, each grouped by in turn
     */
    record Grouping(List<List<Expression>> sets) implements Expression {

        /**
         * The most grouping sets one GROUP BY may make (a CUBE of 12 keys makes 4,096). A CUBE past it is read as its
         * first {@code MOST + 1} sets, which the planner refuses as it refuses them all.
         */
        public static final int MOST = 4096;

        /**
         * Copies the sets.
         *
         * @param sets the key lists
         */
        public Grouping {
            sets = sets.stream().map(List::copyOf).toList();
        }
    }

    /**
     * A star with modifiers, {@code [table.]* EXCLUDE (...) REPLACE (... AS ...)}, or {@code COLUMNS('pattern')} and
     * {@code COLUMNS(*)}, a SELECT item only. It stands for the columns of {@code table} (of every table when null),
     * those whose name {@code pattern} matches when given, less the {@code exclude} names, each {@code replace} name
     * computed by its expression instead. The parser builds it for a star with EXCLUDE or REPLACE and for COLUMNS; the
     * planner expands it to the columns it stands for.
     *
     * @param table   the table or alias; null for every table
     * @param pattern the regular expression a column's name must match; null for every column
     * @param exclude the names left out
     * @param replace the names computed by an expression instead
     */
    record Columns(String table, String pattern, List<String> exclude, List<Replace> replace) implements Expression {

        /**
         * Copies the lists.
         *
         * @param table   the table or alias; null for every table
         * @param pattern the pattern; null for every column
         * @param exclude the names left out
         * @param replace the names computed instead
         */
        public Columns {
            exclude = List.copyOf(exclude);
            replace = List.copyOf(replace);
        }

        /**
         * One {@code expression AS name} of a REPLACE.
         *
         * @param expression the value computed
         * @param name       the column it replaces
         */
        public record Replace(Expression expression, String name) {

            /**
             * Checks the components.
             *
             * @param expression the value computed
             * @param name       the column it replaces
             */
            public Replace {
                Objects.requireNonNull(expression, "expression");
                Objects.requireNonNull(name, "name");
            }
        }
    }

    /**
     * {@code CAST(x AS type)}, {@code TRY_CAST(x AS type)} or {@code x::type}. Decimal and temporal literals are casts
     * of their text.
     *
     * @param operand the value cast
     * @param type    the target type as text, such as {@code INTEGER} or {@code DECIMAL(3,2)}
     * @param lenient whether it is a TRY_CAST, whose value that does not convert is NULL instead of an error
     */
    record Cast(Expression operand, String type, boolean lenient) implements Expression {

        /**
         * Checks the components.
         *
         * @param operand the value cast
         * @param type    the target type
         * @param lenient whether it is a TRY_CAST
         */
        public Cast {
            Objects.requireNonNull(operand, "operand");
            Objects.requireNonNull(type, "type");
        }
    }
}
