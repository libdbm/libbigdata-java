package com.libdbm.bigdata.dataframe.internal;

import com.libdbm.bigdata.core.*;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.expression.Functions;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.*;
import java.util.stream.IntStream;

/**
 * One recorded operation of a DataFrame.
 */
public sealed interface Operation {

    /**
     * This operation as a logical node over {@code input}, lowered with the rest of the plan.
     * Names are resolved against {@code input}'s schema as {@link Columns#find} resolves them.
     *
     * @param input the plan of the operations before this one
     * @return the plan, or an Err for a name more than one side has or a malformed expression
     */
    Result<LogicalPlan, ErrorDetails> lower(LogicalPlan input);

    /**
     * The schema this operation gives a frame whose schema is {@code input}, derived ahead of execution. An operation
     * that reshapes its input derives it through {@link Shape#over}; one that keeps the input's columns passes
     * {@code input} through.
     *
     * @param input the schema of the operation's input
     * @return the schema, or an Err as {@link Shape#over} gives
     */
    default Result<Schema, ErrorDetails> shape(final Schema input) {
        return Shape.over(input, this);
    }

    /**
     * A lazy file source at the root of a frame. The frame's plan is rooted at a logical scan of it, which lowers to a
     * streaming file scan carrying the pushed filter and projection. It is always the first operation, never one that
     * follows another.
     *
     * @param source   the file, its schema, and how to open it with the options its reader was called with
     * @param maxRows  the row cap its reader was called with, or null for none
     * @param maxBytes the byte cap its reader was called with, or null for none
     */
    record Scan(Catalog.Source source, Long maxRows, Long maxBytes) implements Operation {

        /**
         * Checks the source.
         *
         * @param source   the file
         * @param maxRows  the row cap, or null
         * @param maxBytes the byte cap, or null
         */
        public Scan {
            Objects.requireNonNull(source, "source");
        }

        /**
         * The file at {@code location} in {@code storage}, opened through the installed formats with an empty context;
         * no caps of its own.
         *
         * @param storage  where the file is
         * @param location the file
         * @param schema   the file's schema
         * @return the operation
         */
        public static Scan of(final Storage storage, final Location location, final Schema schema) {
            Objects.requireNonNull(storage, "storage");
            Objects.requireNonNull(location, "location");
            return new Scan(new Catalog.Source(location.toString(), schema,
                    () -> Formats.installed().open(storage, location, Context.empty())), null, null);
        }

        /**
         * A scan is the plan's root, never lowered over another plan: throws {@link IllegalStateException}.
         */
        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            throw new IllegalStateException("A scan is only ever a frame's root");
        }
    }

    /**
     * The columns {@code columns}, in that order, under the names given.
     *
     * @param columns the names, as the frame reports them
     */
    record Select(List<String> columns) implements Operation {

        /**
         * Copies the names.
         *
         * @param columns the names
         */
        public Select {
            columns = List.copyOf(columns);
        }

        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            return Columns.schema(input).then(schema -> {
                final var expressions = new ArrayList<LogicalExpression>(columns.size());
                for (final var column : columns) {
                    final var named = Columns.named(schema, column);
                    if (!(named instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                        return named.cast();
                    }
                    expressions.add(value);
                }
                return Result.ok(new LogicalPlan.Projection(input, expressions, columns));
            });
        }
    }

    /**
     * Every column but {@code columns}, each under the name it reports; a name the frame does not have is INVALID
     * {@code Unknown column: name}.
     *
     * @param columns the names to drop, as the frame reports them
     */
    record Drop(List<String> columns) implements Operation {

        /**
         * Copies the names.
         *
         * @param columns the names
         */
        public Drop {
            columns = List.copyOf(columns);
        }

        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            return Columns.schema(input).then(schema -> Columns.names(schema).then(names -> {
                final var dropped = new HashSet<Integer>();
                for (final var column : columns) {
                    final var found = Columns.known(schema, column);
                    if (!(found instanceof Ok<Integer, ErrorDetails>(var at))) {
                        return found.cast();
                    }
                    dropped.add(at);
                }
                final var expressions = new ArrayList<LogicalExpression>();
                final var aliases = new ArrayList<String>();
                for (var i = 0; i < names.size(); i++) {
                    if (!dropped.contains(i)) {
                        expressions.add(Columns.logical(schema.fields().get(i)));
                        aliases.add(names.get(i));
                    }
                }
                return Result.ok(new LogicalPlan.Projection(input, expressions, aliases));
            }));
        }
    }

    /**
     * Every column, those named in {@code renames} under their new names and the others under the names they
     * report; a name the frame does not have is INVALID {@code Unknown column: name}.
     *
     * @param renames each old name, as the frame reports it, to its new name, in the order given
     */
    record Rename(Map<String, String> renames) implements Operation {

        /**
         * Copies the renames, keeping their order.
         *
         * @param renames the renames
         */
        public Rename {
            renames = Collections.unmodifiableMap(new LinkedHashMap<>(renames));
        }

        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            return Columns.schema(input).then(schema -> Columns.names(schema).then(names -> {
                final var targets = new HashMap<Integer, String>();
                for (final var rename : renames.entrySet()) {
                    final var found = Columns.known(schema, rename.getKey());
                    if (!(found instanceof Ok<Integer, ErrorDetails>(var at))) {
                        return found.cast();
                    }
                    targets.put(at, rename.getValue());
                }
                final var expressions = new ArrayList<LogicalExpression>(names.size());
                final var aliases = new ArrayList<String>(names.size());
                for (var i = 0; i < names.size(); i++) {
                    expressions.add(Columns.logical(schema.fields().get(i)));
                    aliases.add(targets.getOrDefault(i, names.get(i)));
                }
                return Result.ok(new LogicalPlan.Projection(input, expressions, aliases));
            }));
        }
    }

    /**
     * Every column under the name it reports, with the column {@code name} replaced in place by {@code expression},
     * or appended when there is none.
     *
     * @param name       the column's name, as the frame reports it
     * @param expression a SQL scalar expression
     */
    record WithColumn(String name, String expression) implements Operation {

        /**
         * Checks the components.
         *
         * @param name       the column's name
         * @param expression the expression's text
         */
        public WithColumn {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(expression, "expression");
        }

        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            return Columns.schema(input).then(schema -> Columns.names(schema).then(names ->
                    Columns.parse(expression, schema).then(computed -> Columns.find(schema, name).map(at -> {
                        final var expressions = new ArrayList<LogicalExpression>(names.size() + 1);
                        for (final var field : schema.fields()) {
                            expressions.add(Columns.logical(field));
                        }
                        final var aliases = new ArrayList<>(names);
                        if (at >= 0) {
                            expressions.set(at, computed);
                        } else {
                            expressions.add(computed);
                            aliases.add(name);
                        }
                        return new LogicalPlan.Projection(input, expressions, aliases);
                    }))));
        }
    }

    /**
     * The rows for which {@code predicate}, a SQL expression as in a WHERE clause, is true; a non-boolean one is
     * INVALID when the plan is lowered.
     *
     * @param predicate the predicate's text
     */
    record Filter(String predicate) implements Operation {

        /**
         * Checks the predicate.
         *
         * @param predicate the predicate's text
         */
        public Filter {
            Objects.requireNonNull(predicate, "predicate");
        }

        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            // A schema that cannot be derived leaves the names as written, for the lowered plan to report.
            final var schema = Columns.schema(input);
            return Columns.parse(predicate, schema.ok() ? schema.value() : new Schema(List.of()))
                    .map(parsed -> new LogicalPlan.Filter(input, parsed));
        }

        @Override
        public Result<Schema, ErrorDetails> shape(final Schema input) {
            return Result.ok(input);
        }
    }

    /**
     * At most {@code count} rows, after skipping {@code offset}. A negative count or offset is INVALID when the plan is
     * lowered, in the words of {@code PhysicalLimit}.
     *
     * @param count  the most rows to keep
     * @param offset the rows to skip first
     */
    record Limit(long count, long offset) implements Operation {

        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            if (count < 0) {
                return Result.fail(Kind.INVALID, "LIMIT must be non-negative, got " + count);
            }
            if (offset < 0) {
                return Result.fail(Kind.INVALID, "OFFSET must be non-negative, got " + offset);
            }
            return Result.ok(new LogicalPlan.Limit(input, count, offset));
        }

        @Override
        public Result<Schema, ErrorDetails> shape(final Schema input) {
            return Result.ok(input);
        }
    }

    /**
     * The rows ordered by {@code column}, NULLs last in both directions, as DuckDB orders them.
     *
     * @param column    the column's name, as the frame reports it
     * @param ascending true for ascending order
     */
    record Sort(String column, boolean ascending) implements Operation {

        /**
         * Checks the column.
         *
         * @param column    the column's name
         * @param ascending true for ascending order
         */
        public Sort {
            Objects.requireNonNull(column, "column");
        }

        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            return Columns.schema(input).then(schema -> Columns.named(schema, column)).map(named ->
                    new LogicalPlan.Sort(input, List.of(new LogicalPlan.Order(named, ascending, false))));
        }

        @Override
        public Result<Schema, ErrorDetails> shape(final Schema input) {
            return Result.ok(input);
        }
    }

    /**
     * The distinct rows over every column, in first-seen order, as SQL's DISTINCT.
     */
    record Distinct() implements Operation {

        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            return Result.ok(new LogicalPlan.Distinct(input));
        }

        @Override
        public Result<Schema, ErrorDetails> shape(final Schema input) {
            return Result.ok(input);
        }
    }

    /**
     * Exactly {@code round(n * fraction)} of the n input rows, chosen uniformly and, with a seed, reproducibly. A
     * fraction outside {@code [0, 1]} is INVALID when the plan is built.
     *
     * @param fraction the fraction to keep
     * @param seed     the seed, or null for an unpredictable one
     */
    record Sample(double fraction, Long seed) implements Operation {

        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            return Result.ok(new LogicalPlan.Sample(input, fraction, seed));
        }

        @Override
        public Result<Schema, ErrorDetails> shape(final Schema input) {
            return Result.ok(input);
        }
    }

    /**
     * One SQL aggregate, grouped by {@code keys}: the keys, each under the name given ({@code name_1} stays
     * {@code name_1}), then each aggregate under its name.
     *
     * @param aggregates the aggregates, in output order
     * @param keys       the keys of the grouping this aggregates ({@code DataFrame.Grouped}), as the frame reports them;
     *                   none for a global aggregate
     */
    record Aggregate(List<DataFrame.Aggregate> aggregates, List<String> keys) implements Operation {

        /**
         * Copies the lists.
         *
         * @param aggregates the aggregates
         * @param keys       the keys
         */
        public Aggregate {
            aggregates = List.copyOf(aggregates);
            keys = List.copyOf(keys);
        }

        /**
         * The SQL aggregate {@code function} names ({@code mean} is {@code AVG}), upper case. Only an aggregate of one
         * column is named here; one that takes more ({@code quantile}, {@code arg_max}) is INVALID, as an unknown one
         * is.
         */
        private static Result<String, ErrorDetails> function(final String function) {
            final var upper = function.toUpperCase(Locale.ROOT);
            final var name = upper.equals("MEAN") ? "AVG" : upper;
            final var found = Functions.find(name).filter(builtin -> Functions.aggregate(name));
            if (found.isEmpty()) {
                return Result.fail(Kind.INVALID, "Unsupported aggregation function: " + function);
            }
            if (found.get().least() > 1 || found.get().most() < 1) {
                return Result.fail(Kind.INVALID, "Aggregation function " + function + " takes " + found.get().least()
                        + " arguments, so agg, which passes one column, cannot call it (use SQL)");
            }
            return Result.ok(name);
        }

        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            return Columns.schema(input).then(schema -> {
                final var groups = new ArrayList<LogicalExpression>(keys.size());
                var bare = true;
                for (final var key : keys) {
                    final var named = Columns.named(schema, key);
                    if (!(named instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                        return named.cast();
                    }
                    groups.add(value);
                    bare &= value instanceof LogicalExpression.Column column && column.name().equals(key);
                }
                final var calls = new ArrayList<LogicalExpression.Aggregate>(aggregates.size());
                final var names = new ArrayList<String>(aggregates.size());
                for (final var aggregate : aggregates) {
                    // The function first, then its column.
                    final var function = function(aggregate.function());
                    if (!(function instanceof Ok<String, ErrorDetails>(var called))) {
                        return function.cast();
                    }
                    final var named = Columns.named(schema, aggregate.column());
                    if (!(named instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                        return named.cast();
                    }
                    // The type is the placeholder SQL's planner gives; the physical builder types it from its
                    // argument.
                    calls.add(new LogicalExpression.Aggregate(new LogicalExpression.Aggregate.Function(called,
                            DataType.FLOAT64), value, false, null));
                    names.add(aggregate.name());
                }
                if (bare) {
                    return Result.ok(new LogicalPlan.Aggregate(input, groups, calls, names));
                }
                // A key named by its number (`name_1`) comes out of the aggregate as its bare name: the projection
                // keeps the name given. The aggregates are named apart from the keys until then, under names no SQL
                // text writes, so an aggregate named as a key's bare name (`name`) does not take its place.
                final var apart = IntStream.range(0, names.size()).mapToObj(i -> "\u0000" + i).toList();
                final var plan = new LogicalPlan.Aggregate(input, groups, calls, apart);
                return Columns.schema(plan).map(output -> {
                    final var expressions = new ArrayList<LogicalExpression>(output.size());
                    for (final var field : output.fields()) {
                        expressions.add(Columns.logical(field));
                    }
                    final var aliases = new ArrayList<>(keys);
                    aliases.addAll(names);
                    return new LogicalPlan.Projection(plan, expressions, aliases);
                });
            });
        }
    }

    /**
     * A SQL {@code USING (on)} join with {@code other}, so the key is one coalesced column; a cross join ignores
     * {@code on}. Each side's columns that carry no qualifier are qualified by its side's name, so the plan tells a
     * colliding non-key column's sides apart; the frame reports them numbered, {@code name} and {@code name_1}, as SQL
     * names them. {@code on} is a name the frames report: a side that reports it numbered ({@code name_1}, from an
     * earlier join) is joined under the names it reports.
     *
     * @param other  the frame joined to this one, whose plan the frame lowers into the same catalog
     * @param schema the other frame's schema, its fields still qualified by side, or null when it cannot be derived
     * @param on     the key, as both frames report it
     * @param type   how the two sides pair
     * @param sides  the qualifiers of the two sides: the frames' names, or {@code left} and {@code right} when the two
     *               are equal ignoring case
     */
    record Join(DataFrame other, Schema schema, String on, DataFrame.Join type, LogicalPlan.Join.Sides sides)
            implements Operation {

        /**
         * Checks the components.
         *
         * @param other  the other frame
         * @param schema the other frame's schema, or null
         * @param on     the key
         * @param type   the join type
         * @param sides  the side qualifiers
         */
        public Join {
            Objects.requireNonNull(other, "other");
            Objects.requireNonNull(on, "on");
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(sides, "sides");
        }

        /**
         * A join is lowered with the other frame's plan, by {@link #combine}: throws {@link IllegalStateException}.
         */
        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            throw new IllegalStateException("A join is lowered with the other frame's plan");
        }

        /**
         * The join of {@code input} with {@code branch}, the plan of {@link #other}.
         *
         * @param input  the plan of the operations before this one
         * @param branch the plan of the other frame
         * @return the join, or an Err for a key that is a bare name more than one side of an input has
         */
        public Result<LogicalPlan, ErrorDetails> combine(final LogicalPlan input, final LogicalPlan branch) {
            final var kind = switch (type) {
                case INNER -> LogicalPlan.Join.Type.INNER;
                case LEFT -> LogicalPlan.Join.Type.LEFT;
                case RIGHT -> LogicalPlan.Join.Type.RIGHT;
                case FULL -> LogicalPlan.Join.Type.FULL;
                case CROSS -> LogicalPlan.Join.Type.CROSS;
            };
            if (type == DataFrame.Join.CROSS) {
                return Result.ok(new LogicalPlan.Join(input, branch, kind, null, null, sides));
            }
            return flat(input).then(left -> flat(branch).map(right ->
                    new LogicalPlan.Join(left, right, kind, null, List.of(on), sides)));
        }

        /**
         * {@code plan}, or a projection of it under the names it reports when it reports {@link #on} under a
         * numbered name, so the key is one column of that name on each side.
         */
        private Result<LogicalPlan, ErrorDetails> flat(final LogicalPlan plan) {
            return Columns.schema(plan).then(schema -> Columns.find(schema, on).then(at -> {
                if (at < 0 || schema.fields().get(at).name().equals(on)) {
                    return Result.ok(plan);
                }
                return Columns.names(schema).map(names -> {
                    final var expressions = new ArrayList<LogicalExpression>(schema.size());
                    for (final var field : schema.fields()) {
                        expressions.add(Columns.logical(field));
                    }
                    return new LogicalPlan.Projection(plan, expressions, names);
                });
            }));
        }

        @Override
        public Result<Schema, ErrorDetails> shape(final Schema input) {
            if (schema == null) {
                return Result.fail(Kind.SCHEMA, "The other frame's schema cannot be derived");
            }
            return Shape.of(List.of(input, schema), scans -> combine(scans.getFirst(), scans.getLast()));
        }
    }

    /**
     * SQL {@code UNION ALL} with {@code other}, matched by position: this frame's names and, per position, the common
     * type of the two sides. A different column count is a SCHEMA failure.
     *
     * @param other  the frame whose rows follow this one's, whose plan the frame lowers into the same catalog
     * @param schema the other frame's schema, its fields still qualified by side, or null when it cannot be derived
     */
    record Union(DataFrame other, Schema schema) implements Operation {

        /**
         * Checks the other frame.
         *
         * @param other  the other frame
         * @param schema the other frame's schema, or null
         */
        public Union {
            Objects.requireNonNull(other, "other");
        }

        /**
         * A union is lowered with the other plan, by {@link #combine}: throws {@link IllegalStateException}.
         */
        @Override
        public Result<LogicalPlan, ErrorDetails> lower(final LogicalPlan input) {
            throw new IllegalStateException("A union is lowered with the other frame's plan");
        }

        /**
         * The union of {@code input} with {@code branch}, the plan of {@link #other}.
         *
         * @param input  the plan of the operations before this one
         * @param branch the plan of the other frame
         * @return the union
         */
        public Result<LogicalPlan, ErrorDetails> combine(final LogicalPlan input, final LogicalPlan branch) {
            return Result.ok(new LogicalPlan.Union(List.of(input, branch)));
        }

        @Override
        public Result<Schema, ErrorDetails> shape(final Schema input) {
            if (schema == null) {
                return Result.fail(Kind.SCHEMA, "The other frame's schema cannot be derived");
            }
            return Shape.of(List.of(input, schema), scans -> combine(scans.getFirst(), scans.getLast()));
        }
    }
}
