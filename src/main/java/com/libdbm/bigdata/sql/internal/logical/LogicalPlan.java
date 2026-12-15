package com.libdbm.bigdata.sql.internal.logical;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.sql.internal.Catalog;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * A node of a logical plan. Its schema carries the placeholder types of unbound columns; the physical builder resolves
 * the real ones. A plan is walked by a {@code switch} over this sealed interface.
 */
public sealed interface LogicalPlan {

    /**
     * The first character of every name the planner makes for itself ({@link #own}): no SQL text can write it, as the
     * parser refuses it in a name.
     */
    String MARK = "\0";

    /**
     * The qualifier prefix of the columns a correlated scalar subquery's join adds, which {@code SELECT *} does not
     * list.
     */
    String SCALAR = own("scalar_sub");

    /**
     * The planner's own name {@code name}: a table, column or function name it makes for itself, which no query can
     * write ({@link #MARK} first), so a user's alias or column never takes it.
     *
     * @param name the name
     * @return the name with the mark first
     */
    static String own(final String name) {
        return MARK + name;
    }

    /**
     * {@code text} with each {@link #MARK} written {@code __}, the readable form EXPLAIN and messages show the
     * planner's own names in.
     *
     * @param text the text
     * @return the text, readable
     */
    static String readable(final String text) {
        return text.replace(MARK, "__");
    }

    /**
     * Whether {@code qualifier} qualifies the planner's own columns, which {@code SELECT *} does not list: a mark's
     * ({@link Mark#SCOPE}), a window's ({@link Window#SCOPE}), a SELECT-list unnest's ({@link Unnest#SCOPE}) or a
     * scalar subquery's ({@link #SCALAR}).
     *
     * @param qualifier a column's qualifier, or null
     * @return whether it is the planner's own
     */
    static boolean internal(final String qualifier) {
        return qualifier != null && (qualifier.equals(Mark.SCOPE) || qualifier.equals(Window.SCOPE)
                || qualifier.equals(Unnest.SCOPE) || qualifier.startsWith(SCALAR));
    }

    /**
     * Whether {@code plan} is a join that adds a scalar subquery's value to its left rows, which {@code SELECT *} reads
     * past: its right side is under a {@link #SCALAR} alias.
     *
     * @param plan the plan
     * @return whether it is such a join
     */
    static boolean scalar(final LogicalPlan plan) {
        return plan instanceof Join join && join.right() instanceof Alias alias && alias.alias().startsWith(SCALAR);
    }

    /**
     * The schema this plan produces.
     *
     * @return the fields of its rows
     */
    Schema schema();

    /**
     * The plans this one reads.
     *
     * @return the inputs, in order; empty for a leaf
     */
    List<LogicalPlan> children();

    /**
     * Read a table. Its schema is the scanned columns qualified by {@code alias}, as the physical scan qualifies them:
     * unqualified, two joined scans that share a column name gave a join schema with a repeated field.
     *
     * @param table      the table's catalog name or file key
     * @param alias      the qualifier of its columns, or null
     * @param source     the table's schema
     * @param projection the columns to read, in order, or null for all (set by projection pushdown)
     * @param filter     the row-group pruning filter, or null (set by filter pushdown)
     */
    record Scan(String table, String alias, Schema source, List<String> projection, RowFilter filter)
            implements
                LogicalPlan {

        /**
         * Checks the components. Throws {@link IllegalArgumentException} for a projected name not in
         * {@code source}.
         *
         * @param table      the table's name
         * @param alias      the qualifier, or null
         * @param source     the table's schema
         * @param projection the columns to read, or null
         * @param filter     the pruning filter, or null
         */
        public Scan {
            Objects.requireNonNull(table, "table");
            Objects.requireNonNull(source, "source");
            if (projection != null) {
                projection = List.copyOf(projection);
                for (final var name : projection) {
                    if (!source.has(name)) {
                        throw new IllegalArgumentException("Field not found: " + name);
                    }
                }
            }
        }

        /**
         * A scan of every column, with no filter.
         *
         * @param table  the table's name
         * @param alias  the qualifier, or null
         * @param source the table's schema
         */
        public Scan(final String table, final String alias, final Schema source) {
            this(table, alias, source, null, null);
        }

        @Override
        public Schema schema() {
            if (projection == null) {
                return alias == null ? source : source.qualify(alias);
            }
            final var fields = new ArrayList<Field>(projection.size());
            for (final var name : projection) {
                fields.add(source.field(name).orElseThrow());
            }
            final var schema = new Schema(fields, source.metadata());
            return alias == null ? schema : schema.qualify(alias);
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of();
        }
    }

    /**
     * The SELECT list.
     *
     * @param input       the rows
     * @param expressions one expression per output column
     * @param aliases     the output names, one per expression
     */
    record Projection(LogicalPlan input, List<LogicalExpression> expressions, List<String> aliases)
            implements
                LogicalPlan {

        /**
         * Checks the components. Throws {@link IllegalArgumentException} when the lists differ in length.
         *
         * @param input       the rows
         * @param expressions the expressions
         * @param aliases     the output names
         */
        public Projection {
            Objects.requireNonNull(input, "input");
            expressions = List.copyOf(expressions);
            aliases = List.copyOf(aliases);
            if (expressions.size() != aliases.size()) {
                throw new IllegalArgumentException("One alias per expression");
            }
        }

        /**
         * The output fields, which may repeat a name when two aliases are equal.
         *
         * @return one field per expression
         */
        public List<Field> fields() {
            final var fields = new ArrayList<Field>(expressions.size());
            for (var i = 0; i < expressions.size(); i++) {
                final var expression = expressions.get(i);
                fields.add(Field.of(aliases.get(i), expression.type(), expression.nullable()));
            }
            return fields;
        }

        /**
         * The output schema; throws {@link IllegalArgumentException} when two aliases are equal.
         */
        @Override
        public Schema schema() {
            return new Schema(fields());
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(input);
        }
    }

    /**
     * WHERE or HAVING.
     *
     * @param input     the rows
     * @param predicate the condition a row must meet
     */
    record Filter(LogicalPlan input, LogicalExpression predicate) implements LogicalPlan {

        /**
         * Checks the components.
         *
         * @param input     the rows
         * @param predicate the condition
         */
        public Filter {
            Objects.requireNonNull(input, "input");
            Objects.requireNonNull(predicate, "predicate");
        }

        @Override
        public Schema schema() {
            return input.schema();
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(input);
        }
    }

    /**
     * A join of two inputs.
     *
     * @param left      the left input
     * @param right     the right input
     * @param type      how the inputs pair
     * @param condition the ON condition, or null
     * @param using     the USING columns, or null
     * @param sides     the qualifiers given to each side's unqualified columns, or null to leave both as they are
     */
    record Join(LogicalPlan left, LogicalPlan right, Type type, LogicalExpression condition, List<String> using,
            Sides sides) implements LogicalPlan {

        /**
         * Checks the components and copies the USING list.
         *
         * @param left      the left input
         * @param right     the right input
         * @param type      the join type
         * @param condition the ON condition, or null
         * @param using     the USING columns, or null
         * @param sides     the side qualifiers, or null
         */
        public Join {
            Objects.requireNonNull(left, "left");
            Objects.requireNonNull(right, "right");
            Objects.requireNonNull(type, "type");
            using = using == null ? null : List.copyOf(using);
        }

        /**
         * The left {@code fields} with the USING columns first, in the USING list's order, then the rest, as standard
         * SQL orders a USING or NATURAL join's columns.
         *
         * @param fields the left side's fields
         * @param using  the USING columns, or null
         * @return the reordered fields
         */
        public static List<Field> using(final List<Field> fields, final List<String> using) {
            if (using == null) {
                return new ArrayList<>(fields);
            }
            final var taken = new boolean[fields.size()];
            final var out = new ArrayList<Field>(fields.size());
            for (final var name : using) {
                for (var i = 0; i < fields.size(); i++) {
                    if (!taken[i] && fields.get(i).name().equals(name)) {
                        taken[i] = true;
                        out.add(fields.get(i));
                        break;
                    }
                }
            }
            for (var i = 0; i < fields.size(); i++) {
                if (!taken[i]) {
                    out.add(fields.get(i));
                }
            }
            return out;
        }

        // The fields that carry no qualifier qualified by name, or schema itself when name is null.
        private static Schema side(final Schema schema, final String name) {
            if (name == null) {
                return schema;
            }
            return new Schema(schema.fields().stream()
                    .map(field -> field.qualifier() == null ? field.withQualifier(name) : field).toList(),
                    schema.metadata());
        }

        /**
         * The left columns for a semi or anti join; otherwise both sides', each qualified by its side, the USING
         * columns first and without their right copy, the side an outer join pads with NULLs nullable.
         *
         * @return the join's schema
         */
        @Override
        public Schema schema() {
            if (type.semi()) {
                return left.schema();
            }
            // An outer join pads its other side with NULLs, as the physical join does.
            final var padLeft = type == Type.RIGHT || type == Type.FULL;
            final var padRight = type == Type.LEFT || type == Type.FULL;
            final var fields = new ArrayList<Field>();
            for (final var field : using(side(left.schema(), sides == null ? null : sides.left()).fields(), using)) {
                fields.add(padLeft ? field.withNullable(true) : field);
            }
            final var others = side(right.schema(), sides == null ? null : sides.right()).fields();
            final var keys = right(others);
            for (final var field : others) {
                if (!keys.contains(field.name())) {
                    fields.add(padRight ? field.withNullable(true) : field);
                }
            }
            return new Schema(fields);
        }

        /**
         * The right side's name of each USING key, given its {@code fields}: in a SQL join, the one field named so in
         * any case, whose stored name the right side keeps ({@code v.Id} for {@code USING (id)}, as DuckDB
         * keeps it), else the key as written; in a DataFrame join, which names its sides, the key as written.
         *
         * @param fields the right side's fields
         * @return the names, in the USING list's order, empty for no USING list
         */
        public List<String> right(final List<Field> fields) {
            if (using == null) {
                return List.of();
            }
            if (sides != null) {
                return using;
            }
            final var out = new ArrayList<String>(using.size());
            for (final var key : using) {
                final var found = fields.stream().map(Field::name).filter(key::equalsIgnoreCase).distinct().toList();
                out.add(found.size() == 1 ? found.getFirst() : key);
            }
            return out;
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(left, right);
        }

        /**
         * How a join pairs its two inputs. The last three emit the left columns only; they
         * filter the left side by whether the right has a match. {@link #ANTI} and {@link #ANTI_NULL_AWARE} differ
         * only in their null handling: {@code NOT EXISTS} counts rows and is indifferent to nulls, while
         * {@code x NOT IN (S)} is UNKNOWN for every row when S holds a null.
         */
        public enum Type {
            /**
             * INNER JOIN.
             */
            INNER,
            /**
             * LEFT [OUTER] JOIN.
             */
            LEFT,
            /**
             * RIGHT [OUTER] JOIN.
             */
            RIGHT,
            /**
             * FULL [OUTER] JOIN.
             */
            FULL,
            /**
             * CROSS JOIN.
             */
            CROSS,
            /**
             * EXISTS, IN (SELECT ...).
             */
            SEMI,
            /**
             * NOT EXISTS.
             */
            ANTI,
            /**
             * NOT IN (SELECT ...).
             */
            ANTI_NULL_AWARE;

            /**
             * Whether this type emits the left columns only.
             *
             * @return true for {@link #SEMI}, {@link #ANTI} and {@link #ANTI_NULL_AWARE}
             */
            public boolean semi() {
                return this == SEMI || this == ANTI || this == ANTI_NULL_AWARE;
            }
        }

        /**
         * The qualifiers of a join's two sides (a DataFrame join names its sides, as SQL's scan aliases do).
         *
         * @param left  the left side's qualifier
         * @param right the right side's qualifier
         */
        public record Sides(String left, String right) {
        }
    }

    /**
     * A mark join. Every {@code left} row once, with a boolean column {@code name} under {@link #SCOPE} saying whether
     * the subquery {@code right} holds a row for it, so IN, NOT IN and EXISTS are read anywhere an expression is. A
     * left row's subquery rows are the pairs {@code condition} (equalities and other conjuncts relating the two sides,
     * two-valued as a WHERE is) keeps, all of them when it is null. Without a {@code probe} the mark is whether there
     * is one (EXISTS); with one it is the OR of {@code probe} over those pairs ({@code x IN}), three-valued: TRUE when
     * one is TRUE, else NULL when one is NULL, else FALSE (no pairs included). {@code SELECT *} does not list the mark.
     *
     * @param left      the rows marked
     * @param right     the subquery
     * @param name      the mark column's name
     * @param condition the pairs' condition, or null for every pair
     * @param probe     the comparison the mark is the OR of, or null for EXISTS
     */
    record Mark(LogicalPlan left, LogicalPlan right, String name, LogicalExpression condition,
            LogicalExpression probe) implements LogicalPlan {

        /**
         * The qualifier of every mark column.
         */
        public static final String SCOPE = own("mark");

        /**
         * Checks the components.
         *
         * @param left      the rows marked
         * @param right     the subquery
         * @param name      the mark column's name
         * @param condition the pairs' condition, or null
         * @param probe     the comparison, or null
         */
        public Mark {
            Objects.requireNonNull(left, "left");
            Objects.requireNonNull(right, "right");
            Objects.requireNonNull(name, "name");
        }

        /**
         * The mark column: boolean, under {@link #SCOPE}.
         *
         * @return its field
         */
        public Field mark() {
            return Field.of(name, DataType.BOOLEAN, true).withQualifier(SCOPE);
        }

        /**
         * The left rows' fields, then the mark.
         */
        @Override
        public Schema schema() {
            final var fields = new ArrayList<>(left.schema().fields());
            fields.add(mark());
            return new Schema(fields, left.schema().metadata());
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(left, right);
        }
    }

    /**
     * GROUP BY and the aggregates. A group key that is a column keeps its name and qualifier; an expression key is
     * named {@code group$i}. Under grouping sets every set is computed in one pass over the input, and each key is NULL
     * in the rows of a set that does not group by it, so typed nullable.
     *
     * @param input      the rows
     * @param groups     the group keys, empty for a global aggregate
     * @param aggregates the aggregates
     * @param aliases    the aggregates' output names, one per aggregate
     * @param sets       the grouping sets, each the indexes of the {@code groups} it groups by; null for a plain GROUP BY,
     *                   the one set of every key
     */
    record Aggregate(LogicalPlan input, List<LogicalExpression> groups, List<LogicalExpression.Aggregate> aggregates,
            List<String> aliases, List<List<Integer>> sets) implements LogicalPlan {

        /**
         * Checks the input and copies the lists.
         *
         * @param input      the rows
         * @param groups     the group keys
         * @param aggregates the aggregates
         * @param aliases    the aggregates' names
         * @param sets       the grouping sets; null for a plain GROUP BY
         */
        public Aggregate {
            Objects.requireNonNull(input, "input");
            groups = List.copyOf(groups);
            aggregates = List.copyOf(aggregates);
            aliases = List.copyOf(aliases);
            sets = sets == null ? null : sets.stream().map(List::copyOf).toList();
        }

        /**
         * A plain GROUP BY.
         *
         * @param input      the rows
         * @param groups     the group keys
         * @param aggregates the aggregates
         * @param aliases    the aggregates' names
         */
        public Aggregate(final LogicalPlan input, final List<LogicalExpression> groups,
                final List<LogicalExpression.Aggregate> aggregates, final List<String> aliases) {
            this(input, groups, aggregates, aliases, null);
        }

        @Override
        public Schema schema() {
            final var fields = new ArrayList<Field>();
            for (var i = 0; i < groups.size(); i++) {
                final var key = groups.get(i);
                final var nullable = sets != null || key.nullable();
                final var field = key instanceof LogicalExpression.Column column
                        ? Field.of(column.name(), key.type(), nullable).withQualifier(column.table())
                        : Field.of(own("group" + i), key.type(), nullable);
                fields.add(field);
            }
            for (var i = 0; i < aggregates.size(); i++) {
                final var aggregate = aggregates.get(i);
                fields.add(Field.of(aliases.get(i), aggregate.type(), aggregate.nullable()));
            }
            return new Schema(fields);
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(input);
        }
    }

    /**
     * Window functions over {@code input}: its rows grouped into partitions by {@code partitions} and ordered within
     * each by {@code orders}, and one column per call, each its value for that row, under {@link #SCOPE}. The calls'
     * types are the physical builder's.
     *
     * @param input      the rows
     * @param partitions the PARTITION BY keys, empty for one partition
     * @param orders     the ORDER BY keys, empty for none
     * @param calls      the window calls, in order
     */
    record Window(LogicalPlan input, List<LogicalExpression> partitions, List<Order> orders, List<Call> calls)
            implements
                LogicalPlan {

        /**
         * The qualifier of every window column.
         */
        public static final String SCOPE = own("window");

        /**
         * Checks the input and copies the lists.
         *
         * @param input      the rows
         * @param partitions the PARTITION BY keys
         * @param orders     the ORDER BY keys
         * @param calls      the window calls
         */
        public Window {
            Objects.requireNonNull(input, "input");
            partitions = List.copyOf(partitions);
            orders = List.copyOf(orders);
            calls = List.copyOf(calls);
        }

        /**
         * The input's fields, then one per call under {@link #SCOPE}.
         */
        @Override
        public Schema schema() {
            final var fields = new ArrayList<>(input.schema().fields());
            for (final var call : calls) {
                fields.add(Field.of(call.name(), DataType.STRING, true).withQualifier(SCOPE));
            }
            return new Schema(fields, input.schema().metadata());
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(input);
        }

        /**
         * Where a frame begins or ends, in order through the partition.
         */
        public enum Bound {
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

        /**
         * One window call: {@code function} over {@code arguments} in {@code frame}, emitted as the column
         * {@code name}.
         *
         * @param function  the function's name, upper case
         * @param arguments the arguments
         * @param frame     the frame
         * @param name      the output column's name, {@code __win$i}
         */
        public record Call(String function, List<LogicalExpression> arguments, Frame frame, String name) {

            /**
             * Checks the components and copies the arguments.
             *
             * @param function  the function
             * @param arguments the arguments
             * @param frame     the frame
             * @param name      the column's name
             */
            public Call {
                Objects.requireNonNull(function, "function");
                arguments = List.copyOf(arguments);
                Objects.requireNonNull(frame, "frame");
                Objects.requireNonNull(name, "name");
            }
        }

        /**
         * A frame: ROWS (or RANGE) from {@code start} to {@code end}, each offset the constant expression of
         * {@code n PRECEDING} and {@code n FOLLOWING}, which the physical builder reads. A RANGE offset is also a
         * bound, {@code low} for the start and {@code high} for the end: each row's bound value, {@code key - offset}
         * or {@code key + offset}.
         *
         * @param rows   true for ROWS, false for RANGE
         * @param start  where the frame begins
         * @param before the start's offset, or null
         * @param end    where the frame ends
         * @param after  the end's offset, or null
         * @param low    the start's RANGE bound, or null
         * @param high   the end's RANGE bound, or null
         */
        public record Frame(boolean rows, Bound start, LogicalExpression before, Bound end, LogicalExpression after,
                Range low, Range high) {

            /**
             * No frame written, with an ORDER BY: from the partition's start to the current row's last peer.
             */
            public static final Frame RUNNING = new Frame(false, Bound.UNBOUNDED_PRECEDING, null, Bound.CURRENT, null,
                    null, null);

            /**
             * No frame written, without an ORDER BY: the whole partition.
             */
            public static final Frame WHOLE = new Frame(true, Bound.UNBOUNDED_PRECEDING, null,
                    Bound.UNBOUNDED_FOLLOWING, null, null, null);

            /**
             * Checks the bounds.
             *
             * @param rows   true for ROWS
             * @param start  the start
             * @param before the start's offset, or null
             * @param end    the end
             * @param after  the end's offset, or null
             * @param low    the start's RANGE bound, or null
             * @param high   the end's RANGE bound, or null
             */
            public Frame {
                Objects.requireNonNull(start, "start");
                Objects.requireNonNull(end, "end");
            }
        }

        /**
         * One bound of a RANGE frame with an offset: each row's bound {@code value} and the
         * order {@code key}, which the physical builder brings to the value's type.
         *
         * @param key   the order key
         * @param value the bound, the key minus or plus the offset
         */
        public record Range(LogicalExpression key, LogicalExpression value) {

            /**
             * Checks the components.
             *
             * @param key   the key
             * @param value the bound
             */
            public Range {
                Objects.requireNonNull(key, "key");
                Objects.requireNonNull(value, "value");
            }
        }
    }

    /**
     * ORDER BY.
     *
     * @param input  the rows
     * @param orders the sort keys, in order
     */
    record Sort(LogicalPlan input, List<Order> orders) implements LogicalPlan {

        /**
         * Checks the input and copies the keys.
         *
         * @param input  the rows
         * @param orders the sort keys
         */
        public Sort {
            Objects.requireNonNull(input, "input");
            orders = List.copyOf(orders);
        }

        @Override
        public Schema schema() {
            return input.schema();
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(input);
        }
    }

    /**
     * One sort key.
     *
     * @param expression the key
     * @param ascending  true for ASC
     * @param nullsFirst true when nulls sort before every value
     */
    record Order(LogicalExpression expression, boolean ascending, boolean nullsFirst) {

        /**
         * Checks the key.
         *
         * @param expression the key
         * @param ascending  true for ASC
         * @param nullsFirst true for NULLS FIRST
         */
        public Order {
            Objects.requireNonNull(expression, "expression");
        }
    }

    /**
     * LIMIT and OFFSET. Each count is a constant expression, a scalar subquery included, which
     * the physical builder reads once: a fraction rounds half up and NULL is none.
     *
     * @param input   the rows
     * @param limit   the most rows to keep, or with {@code percent} the percentage of the rows; null for no limit
     * @param offset  the rows to skip first, or null for none
     * @param percent whether the limit is a percentage of the rows, after the offset
     */
    record Limit(LogicalPlan input, LogicalExpression limit, LogicalExpression offset, boolean percent)
            implements
                LogicalPlan {

        /**
         * Checks the input.
         *
         * @param input   the rows
         * @param limit   the limit, or null
         * @param offset  the offset, or null
         * @param percent whether the limit is a percentage
         */
        public Limit {
            Objects.requireNonNull(input, "input");
        }

        /**
         * At most {@code limit} rows after {@code offset}, each a number or null for none.
         *
         * @param input  the rows
         * @param limit  the limit, or null
         * @param offset the offset, or null
         */
        public Limit(final LogicalPlan input, final Long limit, final Long offset) {
            this(input, limit == null ? null : new LogicalExpression.Literal(limit, DataType.INT64),
                    offset == null ? null : new LogicalExpression.Literal(offset, DataType.INT64), false);
        }

        @Override
        public Schema schema() {
            return input.schema();
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(input);
        }
    }

    /**
     * UNION, INTERSECT or EXCEPT of two inputs. The schema is the left input's.
     *
     * @param left  the left input
     * @param right the right input
     * @param type  the operation
     * @param all   true for the ALL form, which keeps duplicates
     */
    record Operation(LogicalPlan left, LogicalPlan right, Type type, boolean all) implements LogicalPlan {

        /**
         * Checks the components.
         *
         * @param left  the left input
         * @param right the right input
         * @param type  the operation
         * @param all   true for ALL
         */
        public Operation {
            Objects.requireNonNull(left, "left");
            Objects.requireNonNull(right, "right");
            Objects.requireNonNull(type, "type");
        }

        @Override
        public Schema schema() {
            return left.schema();
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(left, right);
        }

        /**
         * The set operations.
         */
        public enum Type {
            /**
             * UNION.
             */
            UNION,
            /**
             * INTERSECT.
             */
            INTERSECT,
            /**
             * EXCEPT.
             */
            EXCEPT
        }
    }

    /**
     * UNION ALL of any number of inputs, in order. A chain of UNION and UNION ALL is planned as
     * one of these (with a {@link Distinct} over the prefix a distinct UNION ends), so nothing nests per branch.
     *
     * @param inputs the inputs, at least one
     */
    record Union(List<LogicalPlan> inputs) implements LogicalPlan {

        /**
         * Copies the inputs. Throws {@link IllegalArgumentException} for none.
         *
         * @param inputs the inputs
         */
        public Union {
            inputs = List.copyOf(inputs);
            if (inputs.isEmpty()) {
                throw new IllegalArgumentException("A union needs an input");
            }
        }

        @Override
        public Schema schema() {
            return inputs.getFirst().schema();
        }

        @Override
        public List<LogicalPlan> children() {
            return inputs;
        }
    }

    /**
     * A recursive CTE (WITH RECURSIVE): the rows of {@code anchor}, then the rows {@code step} gives over the rows the
     * iteration before gave, read as the {@link Working} table named {@code key}, until an iteration gives none.
     * With {@code distinct} (UNION) a row already given is not given again, nor read by the
     * next iteration. Both inputs have {@code schema}'s types and names.
     *
     * @param anchor   the rows of the first iteration
     * @param step     the rows of each iteration after, over the working table
     * @param key      the working table's key, which the step's {@link Working} names
     * @param distinct whether UNION, not UNION ALL
     * @param schema   the fields of the rows
     */
    record Recursive(LogicalPlan anchor, LogicalPlan step, String key, boolean distinct, Schema schema)
            implements
                LogicalPlan {

        /**
         * Checks the components.
         *
         * @param anchor   the first rows
         * @param step     the rows after
         * @param key      the working table's key
         * @param distinct whether UNION
         * @param schema   the fields
         */
        public Recursive {
            Objects.requireNonNull(anchor, "anchor");
            Objects.requireNonNull(step, "step");
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(schema, "schema");
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(anchor, step);
        }
    }

    /**
     * The rows the iteration before gave, inside the step of the {@link Recursive} whose key it names.
     *
     * @param key    the recursive CTE's key
     * @param schema the fields of the rows
     */
    record Working(String key, Schema schema) implements LogicalPlan {

        /**
         * Checks the components.
         *
         * @param key    the key
         * @param schema the fields
         */
        public Working {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(schema, "schema");
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of();
        }
    }

    /**
     * DISTINCT.
     *
     * @param input the rows
     */
    record Distinct(LogicalPlan input) implements LogicalPlan {

        /**
         * Checks the input.
         *
         * @param input the rows
         */
        public Distinct {
            Objects.requireNonNull(input, "input");
        }

        @Override
        public Schema schema() {
            return input.schema();
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(input);
        }
    }

    /**
     * Exactly {@code round(n * fraction)} of the n input rows, chosen uniformly and, with a seed, reproducibly.
     * The input rows decide the sample, so no filter is pushed below it.
     *
     * @param input    the rows
     * @param fraction the fraction to keep, from 0 to 1
     * @param seed     the random seed, or null
     */
    record Sample(LogicalPlan input, double fraction, Long seed) implements LogicalPlan {

        /**
         * Checks the input.
         *
         * @param input    the rows
         * @param fraction the fraction to keep
         * @param seed     the seed, or null
         */
        public Sample {
            Objects.requireNonNull(input, "input");
        }

        @Override
        public Schema schema() {
            return input.schema();
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(input);
        }
    }

    /**
     * A derived relation (a subquery in FROM, a CTE or a view) read under an alias, its output columns qualified by
     * it so the outer query can address {@code alias.col}, a repeated name numbered ({@link Schema#scope(List,
     * String)}). The optimizer rules see through it.
     *
     * @param alias the qualifier
     * @param input the rows
     */
    record Alias(String alias, LogicalPlan input) implements LogicalPlan {

        /**
         * Checks the components.
         *
         * @param alias the qualifier
         * @param input the rows
         */
        public Alias {
            Objects.requireNonNull(alias, "alias");
            Objects.requireNonNull(input, "input");
        }

        @Override
        public Schema schema() {
            return input.schema().scope(alias);
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(input);
        }
    }

    /**
     * A registered frame's plan, read by a query under an alias as a table is. Its scans name
     * tables and lazy sources in {@code catalog}, the frame's own. The optimizer rules see through it, as through an
     * {@link Alias}.
     *
     * @param alias   the qualifier
     * @param input   the frame's plan
     * @param catalog the frame's own catalog
     */
    record Frame(String alias, LogicalPlan input, Catalog catalog) implements LogicalPlan {

        /**
         * Checks the components.
         *
         * @param alias   the qualifier
         * @param input   the frame's plan
         * @param catalog the frame's catalog
         */
        public Frame {
            Objects.requireNonNull(alias, "alias");
            Objects.requireNonNull(input, "input");
            Objects.requireNonNull(catalog, "catalog");
        }

        @Override
        public Schema schema() {
            return input.schema().scope(alias);
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(input);
        }
    }

    /**
     * The rows a {@link LogicalExpression.Marked} expression is evaluated over, given to its plan batch by batch: the
     * pairs of a join whose ON condition it is. A leaf, planned only under such an expression.
     *
     * @param schema the fields of the rows
     */
    record Input(Schema schema) implements LogicalPlan {

        /**
         * Checks the schema.
         *
         * @param schema the fields of the rows
         */
        public Input {
            Objects.requireNonNull(schema, "schema");
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of();
        }
    }

    /**
     * The series {@code range} or {@code generate_series} gives, for each row of {@code input}: each row of the
     * series holds its input row's columns, then the value. The arguments read the input row, so a call reading an
     * earlier FROM entry's columns has those entries as its input; any other has one row of no columns.
     *
     * @param input     the rows each series is made for
     * @param arguments the arguments as written: BIGINT {@code (stop)}, {@code (start, stop)} or
     *                  {@code (start, stop, step)}, or TIMESTAMP {@code (start, stop, step)} with an INTERVAL step
     * @param inclusive whether the stop is a value ({@code generate_series}) or not ({@code range})
     * @param field     the series' column, qualified by the call's alias: BIGINT, or TIMESTAMP for the form with an
     *                  INTERVAL step
     */
    record Series(LogicalPlan input, List<LogicalExpression> arguments, boolean inclusive, Field field)
            implements
                LogicalPlan {

        /**
         * Checks the components and copies the arguments.
         *
         * @param input     the rows
         * @param arguments the arguments
         * @param inclusive whether the stop is a value
         * @param field     the series' column
         */
        public Series {
            Objects.requireNonNull(input, "input");
            arguments = List.copyOf(arguments);
            Objects.requireNonNull(field, "field");
        }

        @Override
        public Schema schema() {
            final var fields = new ArrayList<>(input.schema().fields());
            fields.add(field);
            return new Schema(fields);
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(input);
        }
    }

    /**
     * The elements of {@code lists} for each row of {@code input}, zipped: the n-th row of an input row holds its
     * columns, then each list's n-th element, NULL past a shorter list's end; an input row whose lists are all empty
     * or NULL gives none. A FROM call's one list reads one row of no columns, or the earlier entries it reads; the
     * SELECT list's calls read the query's rows.
     *
     * @param input  the rows each list is read for
     * @param lists  the lists, each a LIST when bound
     * @param fields the elements' columns, one per list; their types are bound in the physical builder
     */
    record Unnest(LogicalPlan input, List<LogicalExpression> lists, List<Field> fields) implements LogicalPlan {

        /**
         * The qualifier of the columns the SELECT list's calls become, which {@code SELECT *} does not list and an
         * aggregating query reads beside its groups.
         */
        public static final String SCOPE = own("unnest");

        /**
         * Checks the components and copies the lists and fields.
         *
         * @param input  the rows
         * @param lists  the lists
         * @param fields the elements' columns
         */
        public Unnest {
            Objects.requireNonNull(input, "input");
            lists = List.copyOf(lists);
            fields = List.copyOf(fields);
        }

        @Override
        public Schema schema() {
            final var all = new ArrayList<>(input.schema().fields());
            all.addAll(fields);
            return new Schema(all);
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of(input);
        }
    }

    /**
     * Literal rows, for {@code VALUES} and the one-row source of a SELECT with no FROM.
     *
     * @param rows   the rows, each one expression per field
     * @param schema the fields
     */
    record Values(List<List<LogicalExpression>> rows, Schema schema) implements LogicalPlan {

        /**
         * Copies the rows.
         *
         * @param rows   the rows
         * @param schema the fields
         */
        public Values {
            rows = rows.stream().map(List::copyOf).toList();
            Objects.requireNonNull(schema, "schema");
        }

        @Override
        public List<LogicalPlan> children() {
            return List.of();
        }
    }
}
