package org.libdbm.bigdata.sql.internal.physical;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.core.internal.Key;
import org.libdbm.bigdata.sql.EngineOptions;
import org.libdbm.bigdata.sql.internal.*;
import org.libdbm.bigdata.sql.internal.Runner.Scope;
import org.libdbm.bigdata.sql.internal.expression.Functions;
import org.libdbm.bigdata.sql.internal.expression.PhysicalAggregateExpression;
import org.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import org.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import org.libdbm.bigdata.sql.internal.spill.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.function.Supplier;

/**
 * GROUP BY and the aggregates, by hashing. The output is one column per group key, then one per aggregate, every one
 * nullable. A global aggregate (no keys) yields exactly one row, even over no input (COUNT is 0, the others NULL); a
 * grouped one yields a row per group, none over no input. Only the groups' keys and accumulators are held, never the
 * rows.
 *
 * <p>When spilling is on, the groups that pass the table's caps, or that the memory manager denies, are partitioned
 * to spill files in the session's directory and aggregated one partition at a time. The values every DISTINCT
 * aggregate holds are bounded together by count and by bytes.
 *
 * <p>Under grouping sets every set is computed in the one pass over the input, with a table of its own (a set of no
 * key is one group, so it gives its row over no input), and each set's rows come out under the whole schema: a key
 * the set does not group by is NULL, and a {@link Functions#GROUPING_SET} aggregate is the set's number.
 *
 * @param input      the rows
 * @param groups     the group keys, empty for a global aggregate
 * @param aggregates the aggregates
 * @param aliases    the aggregates' output names, one per aggregate
 * @param sets       the grouping sets, each the indexes of the {@code groups} it groups by; null for a plain GROUP BY, the
 *                   one set of every key
 * @param options    the engine's settings, for the spill threshold and the output row cap
 */
public record PhysicalAggregate(PhysicalPlan input, List<PhysicalExpression> groups,
                                List<PhysicalAggregateExpression> aggregates, List<String> aliases,
                                List<List<Integer>> sets,
                                EngineOptions options) implements PhysicalPlan {

    private static final Logger LOGGER = LoggerFactory.getLogger(PhysicalAggregate.class);

    /**
     * Checks the components. Throws {@link IllegalArgumentException} when the aggregates and aliases differ in
     * length or two output fields share a qualifier and name.
     *
     * @param input      the rows
     * @param groups     the group keys
     * @param aggregates the aggregates
     * @param aliases    the aggregates' names
     * @param sets       the grouping sets; null for a plain GROUP BY
     * @param options    the engine's settings
     */
    public PhysicalAggregate {
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(options, "options");
        groups = List.copyOf(groups);
        aggregates = List.copyOf(aggregates);
        aliases = List.copyOf(aliases);
        sets = sets == null ? null : sets.stream().map(List::copyOf).toList();
        new Schema(fields(groups, aggregates, aliases));
    }

    /**
     * A plain GROUP BY. Throws as the canonical constructor does.
     *
     * @param input      the rows
     * @param groups     the group keys
     * @param aggregates the aggregates
     * @param aliases    the aggregates' names
     * @param options    the engine's settings
     */
    public PhysicalAggregate(final PhysicalPlan input, final List<PhysicalExpression> groups,
                             final List<PhysicalAggregateExpression> aggregates, final List<String> aliases,
                             final EngineOptions options) {
        this(input, groups, aggregates, aliases, null, options);
    }

    /**
     * The output name of group key {@code expression} at position {@code index}: a column keeps its name, any other
     * expression is {@code group$index}, which the logical planner's {@code Aggregation.key} must match.
     *
     * @param expression the key
     * @param index      its position among the keys
     * @return the name
     */
    public static String name(final PhysicalExpression expression, final int index) {
        return expression instanceof PhysicalColumnExpression column ? column.name() : "group" + index;
    }

    /**
     * The output fields, for the builder to check before it builds an aggregate. A key that is a column keeps its
     * qualifier, so {@code GROUP BY t.id, u.id} gives two {@code id} keys, and every field keeps its decimal precision
     * and scale, so a decimal key or SUM reads back at its scale.
     *
     * @param groups     the group keys
     * @param aggregates the aggregates
     * @param aliases    the aggregates' names, one per aggregate
     * @return the fields, keys first
     */
    public static List<Field> fields(final List<PhysicalExpression> groups,
                                     final List<PhysicalAggregateExpression> aggregates, final List<String> aliases) {
        if (aggregates.size() != aliases.size()) {
            throw new IllegalArgumentException("One alias per aggregate");
        }
        final var fields = new ArrayList<Field>(groups.size() + aggregates.size());
        for (var i = 0; i < groups.size(); i++) {
            final var key = groups.get(i);
            final var qualifier = key instanceof PhysicalColumnExpression column ? column.qualifier() : null;
            fields.add(Field.of(name(key, i), key.type(), true).withQualifier(qualifier)
                    .withDecimal(key.precision(), key.scale()));
        }
        for (var i = 0; i < aggregates.size(); i++) {
            final var aggregate = aggregates.get(i);
            fields.add(Field.of(aliases.get(i), aggregate.type(), true)
                    .withDecimal(aggregate.precision(), aggregate.scale()));
        }
        return fields;
    }

    @Override
    public Schema schema() {
        return new Schema(fields(groups, aggregates, aliases));
    }

    @Override
    public OptionalLong estimate() {
        if (groups.isEmpty()) {
            return OptionalLong.of(1);
        }
        // A group per ten rows.
        final var rows = input.estimate();
        return rows.isPresent() ? OptionalLong.of(Math.max(1, rows.getAsLong() / 10)) : rows;
    }

    @Override
    public Operator execute() {
        return new Aggregator(input.execute(), this);
    }

    /**
     * What one grouping set aggregates.
     *
     * @param set        the set's number, 0 for a plain GROUP BY
     * @param keys       its group keys
     * @param aggregates its aggregates, without {@link Functions#GROUPING_SET}
     * @param aliases    their names
     * @param schema     the schema its groups come out in
     */
    private record Shape(int set, List<PhysicalExpression> keys, List<PhysicalAggregateExpression> aggregates,
                         List<String> aliases, Schema schema) {

        /**
         * The estimated bytes of one group's accumulators, beside its key's bytes.
         */
        long cost() {
            return 96 + 16L * keys.size() + 80L * aggregates.size();
        }
    }

    /**
     * The aggregate's iterator. Each input batch is folded into the group table of each grouping set as it
     * arrives (a plain GROUP BY is the one set of every key). When spilling is on and a table reaches its group or
     * key-byte cap, or the memory manager denies a new group, the rows of groups already in the table still fold in
     * place, and only the rows of new groups are partitioned by key hash to that set's spill files. Those groups are
     * not in the table, so each partition is aggregated on its own after every table is yielded, and no partial
     * result is ever merged. A partition with too many groups is partitioned again, with a salted hash, up to
     * {@link #DEPTH} times.
     */
    private static final class Aggregator implements Operator {

        // The spill files of one partitioning, and the most times a partition is partitioned again.
        private static final int FANOUT = 16;
        private static final int DEPTH = 8;
        // The column naming the set a row overflowed, in the one spill of grouping sets.
        private static final String TAG = "\u0000set";

        private final Operator input;
        private final PhysicalAggregate plan;
        private final Schema schema;
        private final EngineOptions options;
        // One budget across the tables and every partition, so the DISTINCT caps hold across all groups.
        private final Accumulator.Budget budget;
        // The spill session and the memory budget in force when the aggregate was built, as a stream reads its
        // batches outside them: the groups are made under the budget.
        private final Scope scope = Scope.current();
        private final Session session = scope.session();
        // What each grouping set aggregates, by its number.
        private final List<Shape> shapes;
        // Every expression evaluated on the input, whose columns a filter's selection gathers.
        private final List<PhysicalExpression> reads;
        // The tables of the sets not yet yielded, by number, each null once taken.
        private final List<Groups> tables = new ArrayList<>();
        // The partitions still to aggregate, the next first.
        private final Deque<Part> parts = new ArrayDeque<>();
        // The spills being written and the runs not yet deleted, the reader open and the tables holding
        // reservations: close removes them, so an aggregate that fails, times out or is closed part way leaves no
        // spill file.
        private final Spills spills = new Spills(session, "An aggregate");
        private Codec.Reader reader;
        // The table whose batch is out, or that a partition is aggregated in.
        private Groups table;
        // The number of the next set whose table to yield.
        private int turn;
        private boolean started;

        Aggregator(final Operator input, final PhysicalAggregate plan) {
            this.input = input;
            this.plan = plan;
            this.schema = plan.schema();
            this.options = plan.options();
            // A partition's bytes when spilling is on; no byte cap when it is off, as the DISTINCT sets
            // cannot spill.
            this.budget = new Accumulator.Budget(options.rows(), options.spills() ? options.partition()
                    : Long.MAX_VALUE);
            this.shapes = shapes(plan, schema);
            this.reads = reads(plan);
        }

        /**
         * What each set aggregates.
         */
        private static List<Shape> shapes(final PhysicalAggregate plan, final Schema schema) {
            if (plan.sets() == null) {
                return List.of(new Shape(0, plan.groups(), plan.aggregates(), plan.aliases(), schema));
            }
            final var aggregates = new ArrayList<PhysicalAggregateExpression>();
            final var aliases = new ArrayList<String>();
            for (var j = 0; j < plan.aggregates().size(); j++) {
                if (!plan.aggregates().get(j).function().equals(Functions.GROUPING_SET)) {
                    aggregates.add(plan.aggregates().get(j));
                    aliases.add(plan.aliases().get(j));
                }
            }
            final var out = new ArrayList<Shape>(plan.sets().size());
            for (final var set : plan.sets()) {
                final var keys = set.stream().map(plan.groups()::get).toList();
                out.add(new Shape(out.size(), keys, aggregates, aliases, new Schema(fields(keys, aggregates,
                        aliases))));
            }
            return out;
        }

        /**
         * {@code rows} with a last column naming {@code set}, under {@code schema}, the one spill of grouping sets'.
         */
        private static Batch tagged(final Batch rows, final int set, final Schema schema) {
            final var columns = new ArrayList<>(rows.columns());
            final var tags = IntegerColumn.of(TAG, DataType.INT32, Collections.nCopies(rows.rows(), (long) set),
                    false).value();
            columns.add(tags);
            return new Batch(columns, schema, rows.rows());
        }

        /**
         * Every expression the aggregate evaluates on its input: the keys, and each call's parts and FILTER.
         */
        private static List<PhysicalExpression> reads(final PhysicalAggregate plan) {
            final var out = new ArrayList<PhysicalExpression>(plan.groups());
            for (final var aggregate : plan.aggregates()) {
                if (aggregate.argument() != null) {
                    out.add(aggregate.argument());
                }
                out.addAll(aggregate.extras());
                aggregate.order().forEach(key -> out.add(key.expression()));
                if (aggregate.filter() != null) {
                    out.add(aggregate.filter());
                }
            }
            return out;
        }

        @Override
        public Schema schema() {
            return schema;
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            final var checked = Deadline.check();
            if (!(checked instanceof Ok<Void, ErrorDetails>)) {
                return checked.cast();
            }
            if (!started) {
                started = true;
                final var built = build();
                if (!built.ok()) {
                    return built.cast();
                }
            }
            // A table's reservations are held while its batch is out, and freed only when the next batch is
            // asked for.
            if (table != null) {
                table.free();
                table = null;
            }
            while (turn < tables.size()) {
                final var set = turn++;
                final var groups = tables.get(set);
                tables.set(set, null);
                if (groups.size() > 0) {
                    table = groups;
                    return groups.result().then(batch -> widened(shapes.get(set), batch)).map(Optional::of);
                }
                groups.free();
            }
            while (!parts.isEmpty()) {
                final var deadline = Deadline.check();
                if (!deadline.ok()) {
                    return deadline.cast();
                }
                final var drained = drain(parts.pollFirst());
                if (!(drained instanceof Ok<Optional<Batch>, ErrorDetails>(var batch))
                        || batch.isPresent() && batch.get().rows() > 0) {
                    return drained;
                }
            }
            return Result.ok(Optional.empty());
        }

        /**
         * Fold the input into every set's table, partitioning the rows of groups that do not fit to that set's spill
         * files. A set of no key, a global aggregate among them, has its one group, and so its one row, before any
         * input, and never spills. Under grouping sets the rows that do not fit are written once to one spill, each
         * tagged with its set, and partitioned one set after another once the input ends ({@link #split}), so the files
         * open at once do not grow with the number of sets.
         */
        private Result<Void, ErrorDetails> build() {
            // The tables of keys share a partition's bytes, and its groups past the floor.
            final var share = Math.max(1, shapes.stream().filter(shape -> !shape.keys().isEmpty()).count());
            final var caps = new long[shapes.size()];
            final var partitions = new ArrayList<List<Spill>>(shapes.size());
            // Under grouping sets: the one spill of every set's rows that did not fit, their layout, and the sets
            // that overflowed.
            Spill shared = null;
            Schema layout = null;
            final var overflowed = new boolean[shapes.size()];
            for (final var shape : shapes) {
                final var groups = scope.run(() -> new Groups(shape, options.partition() / share));
                tables.add(groups);
                partitions.add(null);
                if (shape.keys().isEmpty()) {
                    groups.create(List.of(), new Key(List.of()), 0);
                } else if (options.spills()) {
                    caps[shape.set()] = plan.sets() == null ? groups(shape) : Math.max(1024, groups(shape) / share);
                }
            }
            while (true) {
                final var pulled = input.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    break;
                }
                // A filter's selection: only the columns the keys and aggregates read are gathered
                // before any is evaluated, so no expression sees a row the filter dropped.
                final var selection = next.get().selection();
                final Result<Batch, ErrorDetails> subset = selection == null ? Result.ok(next.get())
                        : PhysicalExpression.subset(next.get(), selection, reads);
                if (!(subset instanceof Ok<Batch, ErrorDetails>(var batch))) {
                    return subset.cast();
                }
                for (final var shape : shapes) {
                    final var folded = tables.get(shape.set()).fold(batch, caps[shape.set()]);
                    if (!(folded instanceof Ok<int[], ErrorDetails>(var rest))) {
                        return folded.cast();
                    }
                    if (rest.length > 0 && plan.sets() != null) {
                        if (shared == null) {
                            layout = Batch.schema(batch.columns(), batch.schema());
                            final var fields = new ArrayList<>(layout.fields());
                            fields.add(Field.of(TAG, DataType.INT32, false));
                            shared = spills.open(1, new Schema(fields)).getFirst();
                        }
                        final var added = shared.add(tagged(batch.gather(rest), shape.set(), shared.schema()));
                        if (!added.ok()) {
                            return added.cast();
                        }
                        overflowed[shape.set()] = true;
                    } else if (rest.length > 0) {
                        if (partitions.get(shape.set()) == null) {
                            partitions.set(shape.set(), spills.open(FANOUT, Batch.schema(batch.columns(),
                                    batch.schema())));
                        }
                        final var routed = route(batch.gather(rest), partitions.get(shape.set()), 0, shape);
                        if (!routed.ok()) {
                            return routed.cast();
                        }
                    }
                }
                final var deadline = Deadline.check();
                if (!deadline.ok()) {
                    return deadline.cast();
                }
            }
            if (shared != null) {
                final var finished = spills.finish(List.of(shared));
                if (!(finished instanceof Ok<List<Run>, ErrorDetails>(var made))) {
                    return finished.cast();
                }
                final var run = made.getFirst();
                for (final var shape : shapes) {
                    if (overflowed[shape.set()]) {
                        final var split = split(run, layout, shape);
                        if (!split.ok()) {
                            return split;
                        }
                    }
                }
                final var deleted = spills.delete(run);
                if (!deleted.ok()) {
                    return deleted;
                }
            }
            for (final var shape : shapes) {
                final var open = partitions.get(shape.set());
                if (open == null) {
                    continue;
                }
                final var finished = spills.finish(open);
                if (!(finished instanceof Ok<List<Run>, ErrorDetails>(var children))) {
                    return finished.cast();
                }
                for (final var child : children) {
                    parts.addLast(new Part(child, 0, shape));
                }
            }
            return Result.ok(null);
        }

        /**
         * Partition the rows of {@code shape}'s set in the one spill of grouping sets, {@code run}, to 16 spills
         * of {@code layout}, finished before the next set's, and add them to the partitions to aggregate.
         */
        private Result<Void, ErrorDetails> split(final Run run, final Schema layout, final Shape shape) {
            final var read = run.read();
            if (!(read instanceof Ok<Codec.Reader, ErrorDetails>(var opened))) {
                return read.cast();
            }
            reader = opened;
            final var children = spills.open(FANOUT, layout);
            final var width = layout.size();
            while (true) {
                final var pulled = reader.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    break;
                }
                final var batch = next.get();
                final var tags = (IntegerColumn) batch.columns().get(width);
                final var kept = new int[batch.rows()];
                var count = 0;
                for (var row = 0; row < batch.rows(); row++) {
                    if (tags.toLong(row) == shape.set()) {
                        kept[count++] = row;
                    }
                }
                if (count == 0) {
                    continue;
                }
                final var rows = new Batch(batch.columns().subList(0, width), layout, batch.rows())
                        .gather(Arrays.copyOf(kept, count));
                final var routed = route(rows, children, 0, shape);
                if (!routed.ok()) {
                    return routed;
                }
            }
            reader.close();
            reader = null;
            final var finished = spills.finish(children);
            if (!(finished instanceof Ok<List<Run>, ErrorDetails>(var made))) {
                return finished.cast();
            }
            for (final var child : made) {
                parts.addLast(new Part(child, 0, shape));
            }
            return Result.ok(null);
        }

        /**
         * {@code batch}, groups of {@code shape}, under the whole schema. A key the set does
         * not group by is NULL and a {@link Functions#GROUPING_SET} aggregate is the set's number; a plain GROUP BY's
         * batch is already in it.
         */
        private Result<Batch, ErrorDetails> widened(final Shape shape, final Batch batch) {
            if (plan.sets() == null) {
                return Result.ok(batch);
            }
            final var set = plan.sets().get(shape.set());
            final var rows = batch.rows();
            final var columns = new ArrayList<Column>(schema.size());
            for (var k = 0; k < plan.groups().size(); k++) {
                final var name = schema.get(k).name();
                final var at = set.indexOf(k);
                if (at >= 0) {
                    columns.add(batch.columns().get(at).withName(name));
                    continue;
                }
                final var nulls = Kernels.values(name, plan.groups().get(k).type(), Collections.nCopies(rows, null));
                if (!(nulls instanceof Ok<Column, ErrorDetails>(var column))) {
                    return nulls.cast();
                }
                columns.add(column);
            }
            var at = set.size();
            for (var j = 0; j < plan.aggregates().size(); j++) {
                if (!plan.aggregates().get(j).function().equals(Functions.GROUPING_SET)) {
                    columns.add(batch.columns().get(at++));
                    continue;
                }
                final var numbers = Kernels.values(plan.aliases().get(j), DataType.INT64,
                        Collections.nCopies(rows, (long) shape.set()));
                if (!(numbers instanceof Ok<Column, ErrorDetails>(var column))) {
                    return numbers.cast();
                }
                columns.add(column);
            }
            return Result.ok(new Batch(columns, schema, rows));
        }

        /**
         * Aggregate one partition. The partition's result, or empty when it had too many groups and was partitioned
         * again, its children now first among the partitions to aggregate.
         */
        private Result<Optional<Batch>, ErrorDetails> drain(final Part part) {
            // An attempt that gives up discards its accumulators, so its DISTINCT charges must not count twice when
            // the children aggregate the same rows.
            final var mark = budget.mark();
            final var aggregated = aggregate(part.run(), part.shape());
            if (!(aggregated instanceof Ok<Optional<Batch>, ErrorDetails>(var batch))) {
                return aggregated;
            }
            if (batch.isPresent()) {
                final var deleted = spills.delete(part.run());
                return deleted.ok() ? widened(part.shape(), batch.get()).map(Optional::of) : deleted.cast();
            }
            budget.reset(mark);
            if (part.depth() >= DEPTH) {
                return Result.fail(Kind.LIMIT, "GROUP BY exceeds the memory budget: a partition still has too many "
                        + "distinct keys after " + part.depth() + " re-partitions (raise spillThresholdBytes)");
            }
            // Partitioned again with a salt, so keys that shared the parent spread out.
            final var read = part.run().read();
            if (!(read instanceof Ok<Codec.Reader, ErrorDetails>(var opened))) {
                return read.cast();
            }
            reader = opened;
            List<Spill> children = null;
            while (true) {
                final var pulled = reader.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled;
                }
                if (next.isEmpty()) {
                    break;
                }
                if (children == null) {
                    children = spills.open(FANOUT, next.get().schema());
                }
                final var routed = route(next.get(), children, part.depth() + 1, part.shape());
                if (!routed.ok()) {
                    return routed.cast();
                }
            }
            reader.close();
            reader = null;
            final var deleted = spills.delete(part.run());
            if (!deleted.ok() || children == null) {
                return deleted.ok() ? Result.ok(Optional.empty()) : deleted.cast();
            }
            final var finished = spills.finish(children);
            if (!(finished instanceof Ok<List<Run>, ErrorDetails>(var made))) {
                return finished.cast();
            }
            for (final var child : made.reversed()) {
                parts.addFirst(new Part(child, part.depth() + 1, part.shape()));
            }
            return Result.ok(Optional.empty());
        }

        /**
         * The groups of {@code shape} in {@code run} as one batch, or empty when they pass the table's caps. Only the
         * groups are held, so a key shared by many rows stays bounded.
         */
        private Result<Optional<Batch>, ErrorDetails> aggregate(final Run run, final Shape shape) {
            final var read = run.read();
            if (!(read instanceof Ok<Codec.Reader, ErrorDetails>(var opened))) {
                return read.cast();
            }
            reader = opened;
            final var groups = table = scope.run(() -> new Groups(shape, options.partition()));
            try {
                while (true) {
                    final var pulled = reader.next();
                    if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                        return pulled;
                    }
                    if (next.isEmpty()) {
                        break;
                    }
                    final var folded = groups.fold(next.get(), groups(shape));
                    if (!(folded instanceof Ok<int[], ErrorDetails>(var rest))) {
                        return folded.cast();
                    }
                    if (rest.length > 0) {
                        return Result.ok(Optional.empty());
                    }
                }
                return groups.result().map(Optional::of);
            } finally {
                groups.free();
                table = null;
                reader.close();
                reader = null;
            }
        }

        /**
         * The most groups a table of {@code shape} holds: about as many accumulators as a partition's bytes cover
         * ({@link EngineOptions#partition}, at least 1 MiB), and at least 1,024.
         */
        private long groups(final Shape shape) {
            return Math.max(1024, options.partition() / shape.cost());
        }

        /**
         * Route the rows of {@code batch} to {@code partitions} by the hash of their group key of {@code shape}.
         */
        private Result<Void, ErrorDetails> route(final Batch batch, final List<Spill> partitions, final int salt,
                                                 final Shape shape) {
            final var keys = new ArrayList<Column>(shape.keys().size());
            for (final var group : shape.keys()) {
                final var evaluated = group.column(batch);
                if (!(evaluated instanceof Ok<Column, ErrorDetails>(var column))) {
                    return evaluated.cast();
                }
                keys.add(column);
            }
            return Spill.route(batch, partitions, row -> Key.of(keys, row), salt,
                    Batch.schema(batch.columns(), batch.schema()));
        }

        @Override
        public void close() {
            final var steps = new ArrayList<Supplier<Result<Void, ErrorDetails>>>();
            final var open = reader;
            if (open != null) {
                steps.add(() -> {
                    open.close();
                    return Result.ok(null);
                });
            }
            steps.add(() -> {
                input.close();
                return Result.ok(null);
            });
            final var held = new ArrayList<Groups>(tables);
            held.add(table);
            for (final var groups : held) {
                if (groups != null) {
                    steps.add(() -> {
                        groups.free();
                        return Result.ok(null);
                    });
                }
            }
            steps.add(spills::release);
            final var released = Operator.release(steps);
            if (!released.ok()) {
                LOGGER.warn("Failed to remove an aggregate's spill files: {}", released.error().message());
            }
            reader = null;
            table = null;
            tables.clear();
            parts.clear();
        }

        /**
         * A partition left to aggregate.
         *
         * @param run   its rows
         * @param depth how many times its rows were partitioned again
         * @param shape what its set aggregates
         */
        private record Part(Run run, int depth, Shape shape) {
        }

        /**
         * The in-memory table of one grouping set: each group's key values and accumulators, and the bytes its keys
         * hold. Each row's group is found by a {@link KeyTable} when every key has a lane,
         * else by a map from each key's boxed value; a batch whose key has no lane form moves the groups to the map,
         * where this batch and the rest are keyed.
         */
        private final class Groups {

            // The groups one reservation asks for.
            private static final int BLOCK = 64;

            private final Shape shape;
            // The bytes of keys past which no group is made under a cap.
            private final long limit;
            // Otherwise: Key groups NaN with NaN, and compares binary and nested values by content.
            private final Map<Key, Integer> ids = new HashMap<>();
            private final List<List<Object>> keys = new ArrayList<>();
            // Each aggregate's state across the groups, and the number of groups.
            private final States[] states;
            // The groups' share of the engine's memory budget, returned by free.
            private final MemoryManager.Reservation reservation = MemoryManager.reservation();
            // The groups while every key has a lane in the table; null once a batch's key has no lane form, the
            // groups then moved to ids and keys.
            private KeyTable table;
            private int count;
            // The bytes of the group keys, weighed by their payload so a wide key cannot pass under the group count.
            private long bytes;
            // Set once the memory manager denies a group, and kept: a group routed to a partition must not later be
            // made here too when memory frees up, or it would be yielded twice.
            private boolean full;
            // Bytes reserved for groups not yet made: a reservation asks for BLOCK groups' bytes, so the memory
            // manager is not asked once a group.
            private long credit;
            // Each row's group in the batch being folded, kept across batches; a global table never writes it, so
            // every row stays in group 0.
            private int[] buffer = new int[0];

            Groups(final Shape shape, final long limit) {
                this.shape = shape;
                this.limit = limit;
                for (var i = 0; i < shape.keys().size(); i++) {
                    keys.add(new ArrayList<>());
                }
                this.states = new States[shape.aggregates().size()];
                for (var j = 0; j < states.length; j++) {
                    states[j] = States.of(shape.aggregates().get(j), budget, !shape.keys().isEmpty());
                }
                if (shape.keys().isEmpty()) {
                    return;
                }
                for (final var key : shape.keys()) {
                    if (!KeyTable.holds(key.type(), key.precision())) {
                        Choice.note("aggregate", false, "a " + key.type() + " key has no lane");
                        return;
                    }
                }
                table = new KeyTable(shape.schema().fields().subList(0, shape.keys().size()), reservation);
                Choice.note("aggregate", true, "every key has a lane");
            }

            int size() {
                return count;
            }

            /**
             * Fold {@code batch} in: each row's key finds its group, made when new and there is room, and each
             * aggregate whose FILTER holds on the row takes its argument's value, and its extras' and ORDER BY
             * keys' values. With a {@code cap} (0 for none), once the table holds that many groups or its limit's
             * bytes of keys, a row whose group is new is left out. The rows left out, none when every row was folded.
             */
            Result<int[], ErrorDetails> fold(final Batch batch, final long cap) {
                final var columns = new ArrayList<Column>(shape.keys().size());
                for (final var group : shape.keys()) {
                    final var evaluated = group.column(batch);
                    if (!(evaluated instanceof Ok<Column, ErrorDetails>(var column))) {
                        return evaluated.cast();
                    }
                    columns.add(column);
                }
                final var arguments = new Column[states.length];
                final var masks = new BoolMask[states.length];
                final var extras = new Column[states.length][];
                for (var j = 0; j < states.length; j++) {
                    final var aggregate = shape.aggregates().get(j);
                    if (aggregate.argument() != null) {
                        final var evaluated = aggregate.argument().column(batch);
                        if (!(evaluated instanceof Ok<Column, ErrorDetails>(var column))) {
                            return evaluated.cast();
                        }
                        arguments[j] = column;
                    }
                    // The extras, then the ORDER BY keys.
                    final var parts = new ArrayList<PhysicalExpression>(aggregate.extras());
                    aggregate.order().forEach(key -> parts.add(key.expression()));
                    if (!parts.isEmpty()) {
                        extras[j] = new Column[parts.size()];
                        for (var k = 0; k < extras[j].length; k++) {
                            final var evaluated = parts.get(k).column(batch);
                            if (!(evaluated instanceof Ok<Column, ErrorDetails>(var column))) {
                                return evaluated.cast();
                            }
                            extras[j][k] = column;
                        }
                    }
                    if (aggregate.filter() != null) {
                        final var masked = aggregate.filter().mask(batch);
                        if (!(masked instanceof Ok<BoolMask, ErrorDetails>(var mask))) {
                            return masked.cast();
                        }
                        masks[j] = mask;
                    }
                }
                final var rows = batch.rows();
                if (buffer.length < rows) {
                    buffer = new int[rows];
                }
                final var assigned = buffer;
                if (!columns.isEmpty()) {
                    final var typed = table != null && table.assign(columns, rows, assigned, size -> admit(size, cap));
                    if (!typed) {
                        if (table != null) {
                            leave();
                        }
                        for (var row = 0; row < rows; row++) {
                            final var key = Key.of(columns, row);
                            final var found = ids.get(key);
                            assigned[row] = found != null ? found : create(key.parts(), key, cap);
                        }
                    }
                }
                var left = 0;
                for (var row = 0; row < rows; row++) {
                    if (assigned[row] < 0) {
                        left++;
                    }
                }
                final var rest = new int[left];
                for (int row = 0, at = 0; at < left; row++) {
                    if (assigned[row] < 0) {
                        rest[at++] = row;
                    }
                }
                // Each aggregate's state takes the batch in one pass over the group ids; FILTER (WHERE ...) feeds an
                // aggregate only the rows where its condition is TRUE.
                for (var j = 0; j < states.length; j++) {
                    states[j].grow(count);
                    states[j].update(assigned, arguments[j], masks[j], extras[j], rows);
                }
                final var charged = budget.check();
                return charged.ok() ? Result.ok(rest) : charged.cast();
            }

            /**
             * A new group for the key {@code parts}, with an empty accumulator per aggregate; its index, or -1 when
             * the table has no room for it. The first group is always made, so the aggregate makes progress.
             */
            int create(final List<Object> parts, final Key key, final long cap) {
                if (!admit(key.bytes(), cap)) {
                    return -1;
                }
                final var id = count - 1;
                ids.put(key, id);
                for (var g = 0; g < parts.size(); g++) {
                    keys.get(g).add(parts.get(g));
                }
                return id;
            }

            /**
             * Whether a new group whose key holds {@code size} bytes fits under {@code cap} (0 for none), the
             * table's limit and the memory manager; if so it is counted, and each aggregate's state makes room for
             * it when the batch is folded. The manager is asked for {@link #BLOCK} groups' bytes at a time
             * ({@link #credit}), and for the one group's alone when it refuses the block, so a table is full at the
             * same budget. The first group always fits, so the aggregate makes progress.
             */
            private boolean admit(final long size, final long cap) {
                if (cap > 0 && (count >= cap || bytes >= limit) || full) {
                    return false;
                }
                // The per-group estimate: the key's bytes and a fixed cost per column.
                final var each = size + shape.cost();
                if (shape.keys().isEmpty() || each <= credit) {
                    credit -= shape.keys().isEmpty() ? 0 : each;
                } else if (reservation.within(BLOCK * each)) {
                    credit += (BLOCK - 1) * each;
                } else if (!reservation.reserve(each) && count > 0) {
                    full = true;
                    return false;
                }
                bytes += size;
                count++;
                return true;
            }

            /**
             * Move the table's groups to the map, keyed as the map keys them.
             */
            private void leave() {
                final var columns = new ArrayList<Column>(keys.size());
                for (var g = 0; g < keys.size(); g++) {
                    columns.add(table.column(g, "key", count));
                }
                for (var group = 0; group < count; group++) {
                    final var key = Key.of(columns, group);
                    ids.put(key, group);
                    for (var g = 0; g < keys.size(); g++) {
                        keys.get(g).add(key.parts().get(g));
                    }
                }
                table = null;
                Choice.note("aggregate", false, "a batch's key has no lane form");
            }

            /**
             * The table as one batch: the keys typed by the set's schema, then each aggregate's results.
             */
            Result<Batch, ErrorDetails> result() {
                final var columns = new ArrayList<Column>(shape.schema().size());
                for (var g = 0; g < keys.size(); g++) {
                    final var field = shape.schema().get(g);
                    if (table != null) {
                        columns.add(table.column(g, field.name(), count));
                        continue;
                    }
                    final var column = Kernels.values(field.name(), field.type(), keys.get(g));
                    if (!(column instanceof Ok<Column, ErrorDetails>(var value))) {
                        return column.cast();
                    }
                    columns.add(value);
                }
                for (var j = 0; j < states.length; j++) {
                    // A global aggregate's one group has state though no batch came.
                    states[j].grow(count);
                    final var column = states[j].column(shape.aliases().get(j), shape.aggregates().get(j).type(),
                            count);
                    if (!(column instanceof Ok<Column, ErrorDetails>(var value))) {
                        return column.cast();
                    }
                    columns.add(value);
                }
                return Result.ok(new Batch(columns, shape.schema(), count));
            }

            /**
             * Return every reservation to the memory manager. Idempotent.
             */
            void free() {
                reservation.release();
            }
        }
    }
}
