package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.BoolMask;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import com.libdbm.bigdata.sql.internal.spill.Codec;
import com.libdbm.bigdata.sql.internal.spill.Run;
import com.libdbm.bigdata.sql.internal.spill.Session;
import com.libdbm.bigdata.sql.internal.spill.Spill;
import com.libdbm.bigdata.sql.internal.spill.Spills;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.stream.Stream;

/**
 * A mark join. Every left row once, with a boolean {@link #mark} column saying whether the subquery on the right holds
 * a row for it, so EXISTS and IN are read anywhere an expression is.
 *
 * <p>A left row's subquery rows are the right rows its key columns equal and {@link #residual} keeps (two-valued, as a
 * WHERE is). Without a {@link #probe} the mark is whether there is one; with one it is the OR of the probe over them:
 * TRUE when one is TRUE, else NULL when one is NULL, else FALSE.
 *
 * <p>The right side is hashed by its correlation keys and, when it passes the spill threshold or the memory manager
 * denies it, both sides are partitioned by them to spill files in the session's directory, so every row of a group
 * meets its left rows in one partition; a partition still too large is partitioned again with a salted hash, and at
 * the recursion cap marked in blocks. With no correlation key and an equality probe, the sides partition by the
 * probe's value instead, and the NULL cases are decided from the whole right side, which is counted as it is read.
 * Anything else compares every pair, the right side buffered or spilled to one run and read again for each left
 * batch, counted against {@link EngineOptions#pairs}. Every way gives the marks it gives in memory.
 *
 * @param left     the rows marked
 * @param right    the subquery
 * @param keys     the correlation equalities, a left key column to a right one; empty for none
 * @param residual the conjuncts beyond the keys, over {@link PhysicalHashJoin#pairs}, or null
 * @param probe    the comparison the mark is the OR of, over {@link PhysicalHashJoin#pairs}; null for EXISTS
 * @param equal    when the probe is {@code x = y}, x over the left side alone and y over the right alone, so a row's
 *                 equal values are found by hash; null otherwise
 * @param mark     the mark column
 * @param options  the engine's settings: the spill threshold and the pair cap
 */
public record PhysicalMarkJoin(PhysicalPlan left, PhysicalPlan right, List<PhysicalHashJoin.Equality> keys,
        PhysicalExpression residual, PhysicalExpression probe, Equal equal, Field mark,
        EngineOptions options)
        implements
            PhysicalPlan {

    // A row's mark so far, each greater state winning, as OR's result does.
    private static final byte FALSE = 0;
    private static final byte NULL = 1;
    private static final byte TRUE = 2;

    /**
     * Checks the components and copies the keys.
     *
     * @param left     the rows marked
     * @param right    the subquery
     * @param keys     the correlation equalities
     * @param residual the residual, or null
     * @param probe    the probe, or null
     * @param equal    the probe's operands when an equality, or null
     * @param mark     the mark column
     * @param options  the engine's settings
     */
    public PhysicalMarkJoin {
        Objects.requireNonNull(left, "left");
        Objects.requireNonNull(right, "right");
        Objects.requireNonNull(mark, "mark");
        Objects.requireNonNull(options, "options");
        keys = List.copyOf(keys);
    }

    @Override
    public Schema schema() {
        final var fields = new ArrayList<>(left.schema().fields());
        fields.add(mark);
        return new Schema(fields);
    }

    @Override
    public OptionalLong estimate() {
        return left.estimate();
    }

    @Override
    public Operator execute() {
        return new Marker(this, left.execute(), right.execute());
    }

    /**
     * The operands of an equality probe {@code x = y}.
     *
     * @param left  x, over the left side's rows
     * @param right y, over the right side's rows
     */
    public record Equal(PhysicalExpression left, PhysicalExpression right) {

        /**
         * Checks the components.
         *
         * @param left  x
         * @param right y
         */
        public Equal {
            Objects.requireNonNull(left, "left");
            Objects.requireNonNull(right, "right");
        }
    }

    /**
     * The whole right side's facts, when there is no correlation key: whether it has a row, and a NULL value.
     */
    private record Whole(boolean rows, boolean nulls) {
    }

    /**
     * A group and an equality probe's value, as the right side holds them.
     */
    private record Pair(Object group, Object value) {
    }

    /**
     * The subquery rows of one build: by group (a row's correlation key, or one group of every row when there is
     * none), and for an equality probe, the (group, value) pairs present and the groups holding a NULL value.
     */
    private static final class Marks {

        private final Batch build;
        private final Map<Object, List<Integer>> groups = new HashMap<>();
        private final Set<Pair> values = new HashSet<>();
        private final Set<Object> nulls = new HashSet<>();

        Marks(final Batch build) {
            this.build = build;
        }
    }

    /**
     * The mark join's iterator. On the first pull it reads the right side and pushes the tasks that mark; each
     * pull then steps the task on top of the stack until a batch is queued.
     */
    private static final class Marker implements Operator {

        private static final int SIZE = PhysicalTableScan.SIZE;
        // What a NULL partition key routes by: every NULL key of both sides to one partition.
        private static final Key NONE = new Key(List.of());
        // The one group of a right side with no correlation key.
        private static final Object ALL = Boolean.TRUE;

        private final PhysicalMarkJoin plan;
        private final Operator left;
        private final Operator right;
        private final Schema schema;
        private final List<PhysicalHashJoin.Reference> leftKeys;
        private final List<PhysicalHashJoin.Reference> rightKeys;
        // The key columns' decimal scales, an integer or float key against a decimal one taking scale 0.
        private final Integer[] lefts;
        private final Integer[] rights;
        private final boolean[] safe;
        // The decimal scale each equality operand's values key at.
        private final Integer near;
        private final Integer far;
        private final Tasks tasks = new Tasks();
        // The right side's share of the engine's memory budget, held until close.
        private final MemoryManager.Reservation reservation = MemoryManager.reservation();
        // A partition's share, held while the partition is probed.
        private final MemoryManager.Reservation local = MemoryManager.reservation();
        // The spills being written and the runs not yet deleted, in the spill session in force when the join was
        // built, as a stream reads its batches outside it, which close removes.
        private final Spills spills = new Spills(Session.current().orElse(null), "A mark join");
        // The spill threshold, or none with spilling off.
        private final long limit;
        private List<Field> pairs;
        private List<Integer> reads;
        private long compared;

        Marker(final PhysicalMarkJoin plan, final Operator left, final Operator right) {
            this.plan = plan;
            this.left = left;
            this.right = right;
            this.schema = plan.schema();
            this.limit = plan.options().spills() ? plan.options().threshold() : Long.MAX_VALUE;
            this.leftKeys = plan.keys().stream().map(PhysicalHashJoin.Equality::left).toList();
            this.rightKeys = plan.keys().stream().map(PhysicalHashJoin.Equality::right).toList();
            final var count = plan.keys().size();
            this.lefts = new Integer[count];
            this.rights = new Integer[count];
            this.safe = new boolean[count];
            for (var j = 0; j < count; j++) {
                final var key = plan.keys().get(j);
                safe[j] = key.safe();
                lefts[j] = PhysicalHashJoin.Joiner.scale(left.schema(), key.left());
                rights[j] = PhysicalHashJoin.Joiner.scale(right.schema(), key.right());
                if (lefts[j] != null && rights[j] == null
                        && PhysicalHashJoin.Joiner.number(right.schema(), key.right())) {
                    rights[j] = 0;
                } else if (rights[j] != null && lefts[j] == null
                        && PhysicalHashJoin.Joiner.number(left.schema(), key.left())) {
                    lefts[j] = 0;
                }
            }
            final var equal = plan.equal();
            final var a = equal == null ? null : decimal(equal.left());
            final var b = equal == null ? null : decimal(equal.right());
            if (a != null && b == null && number(equal.right())) {
                this.near = a;
                this.far = 0;
            } else if (b != null && a == null && number(equal.left())) {
                this.near = 0;
                this.far = b;
            } else {
                this.near = a;
                this.far = b;
            }
        }

        private static Integer decimal(final PhysicalExpression expression) {
            return expression.type() == DataType.DECIMAL ? Objects.requireNonNullElse(expression.scale(), 0) : null;
        }

        private static boolean number(final PhysicalExpression expression) {
            final var type = expression.type();
            return type.integer() || type == DataType.FLOAT32 || type == DataType.FLOAT64;
        }

        // Whether the right side is hashed by correlation key.
        private boolean keyed() {
            return !plan.keys().isEmpty();
        }

        // Whether a group's rows decide the mark without comparing pairs: no residual, and no probe (EXISTS) or an
        // equality found by hash.
        private boolean hashed() {
            return plan.residual() == null && (plan.probe() == null || plan.equal() != null);
        }

        @Override
        public Schema schema() {
            return schema;
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            return tasks.next(this::start);
        }

        /**
         * Read the right side and push the tasks that mark.
         */
        private Result<Void, ErrorDetails> start() {
            Malformed.unwrap(reads());
            if (!keyed() && !(plan.equal() != null && plan.residual() == null)) {
                return Side.of(right, spills, reservation, limit).map(side -> {
                    tasks.push(new Compare(side));
                    return null;
                });
            }
            // With no correlation key, the NULL cases depend on the whole right side: whether it has a row, and
            // whether one's value is NULL.
            var rows = false;
            var nulls = false;
            final var buffer = new ArrayList<Batch>();
            var bytes = 0L;
            List<Spill> rightParts = null;
            List<Spill> leftParts = null;
            while (true) {
                final var next = Malformed.unwrap(right.next());
                if (next.isEmpty()) {
                    break;
                }
                final var batch = next.get();
                if (!keyed() && batch.rows() > 0) {
                    rows = true;
                    if (!nulls) {
                        final var found = Malformed.unwrap(values(batch, false));
                        nulls = found.contains(null);
                    }
                }
                if (rightParts == null) {
                    if (!reservation.over(bytes, batch.memory(), limit)) {
                        buffer.add(batch);
                        bytes += batch.memory();
                        continue;
                    }
                    rightParts = spills.open(Tasks.FANOUT, Batch.schema(batch.columns(), right.schema()));
                    leftParts = spills.open(Tasks.FANOUT, left.schema());
                    for (final var buffered : buffer) {
                        Malformed.unwrap(route(buffered, rightParts, false, 0));
                    }
                    // The buffered right rows are on disk now.
                    buffer.clear();
                    reservation.release();
                }
                Malformed.unwrap(route(batch, rightParts, false, 0));
            }
            final var whole = keyed() ? null : new Whole(rows, nulls);
            if (rightParts == null) {
                final var marks = Malformed
                        .unwrap(PhysicalHashJoin.Joiner.whole(buffer, right.schema()).then(this::build));
                tasks.push(new Probe(marks, new PhysicalHashJoin.Replay(List.of(), left), whole));
                return Result.ok(null);
            }
            while (true) {
                final var next = Malformed.unwrap(left.next());
                if (next.isEmpty()) {
                    break;
                }
                Malformed.unwrap(route(next.get(), leftParts, true, 0));
            }
            final var rightRuns = Malformed.unwrap(spills.finish(rightParts));
            final var leftRuns = Malformed.unwrap(spills.finish(leftParts));
            for (var p = Tasks.FANOUT - 1; p >= 0; p--) {
                tasks.push(new Partition(rightRuns.get(p), leftRuns.get(p), 0, whole));
            }
            return Result.ok(null);
        }

        /**
         * The fields of the pair schema the residual and the probe read, by index: all of them when one cannot say.
         */
        private Result<Void, ErrorDetails> reads() {
            pairs = PhysicalHashJoin.pairs(left.schema(), right.schema());
            final var read = Stream.of(plan.residual(), plan.probe()).filter(Objects::nonNull).toList();
            return PhysicalHashJoin.reads(pairs, read).map(indices -> {
                reads = indices;
                return null;
            });
        }

        /**
         * The canonical equality operand value of each row of {@code batch}, the left operand's when {@code near}.
         */
        private Result<List<Object>, ErrorDetails> values(final Batch batch, final boolean near) {
            final var operand = near ? plan.equal().left() : plan.equal().right();
            final var scale = near ? this.near : this.far;
            return operand.column(batch).map(column -> {
                final var out = new ArrayList<Object>(batch.rows());
                for (var i = 0; i < batch.rows(); i++) {
                    final var value = column.value(i);
                    out.add(value == null ? null : Key.canonical(value, scale));
                }
                return out;
            });
        }

        /**
         * Each row's correlation key over {@code batch}, the left side's when {@code near}; null for none.
         */
        private Result<IntFunction<Object>, ErrorDetails> keys(final Batch batch, final boolean near) {
            final var columns = PhysicalHashJoin.Joiner.columns(batch, near ? leftKeys : rightKeys);
            final var scales = near ? lefts : rights;
            return columns.map(values -> row -> PhysicalHashJoin.Joiner.key(values, scales, safe, row));
        }

        /**
         * Each row's partition key: its correlation key, else its equality operand's value.
         */
        private Result<IntFunction<Object>, ErrorDetails> part(final Batch batch, final boolean near) {
            if (keyed()) {
                return keys(batch, near);
            }
            return values(batch, near).map(values -> values::get);
        }

        /**
         * Route the rows of {@code batch} to {@code partitions} by their partition key, salted by {@code salt}.
         */
        private Result<Void, ErrorDetails> route(final Batch batch, final List<Spill> partitions, final boolean near,
                final int salt) {
            final var key = Malformed.unwrap(part(batch, near));
            return Spill.route(batch, partitions, row -> Objects.requireNonNullElse(key.apply(row), NONE), salt,
                    Batch.schema(batch.columns(), batch.schema()));
        }

        /**
         * The groups of the right rows in {@code build}. A NULL key equals no left row.
         */
        private Result<Marks, ErrorDetails> build(final Batch build) {
            final var marks = new Marks(build);
            IntFunction<Object> group = row -> ALL;
            if (keyed()) {
                final var key = Malformed.unwrap(keys(build, false));
                group = key;
            }
            List<Object> values = null;
            if (plan.equal() != null) {
                final var value = Malformed.unwrap(values(build, false));
                values = value;
            }
            for (var j = 0; j < build.rows(); j++) {
                Malformed.unwrap(Deadline.check(j));
                final var g = group.apply(j);
                if (g == null) {
                    continue;
                }
                marks.groups.computeIfAbsent(g, ignored -> new ArrayList<>()).add(j);
                if (values == null) {
                    continue;
                }
                final var value = values.get(j);
                if (value == null) {
                    marks.nulls.add(g);
                } else {
                    marks.values.add(new Pair(g, value));
                }
            }
            return Result.ok(marks);
        }

        /**
         * Raise {@code states}, the marks of {@code batch}'s rows, by the right rows in {@code marks}.
         * {@code whole} holds the whole right side's facts when there is no correlation key (a
         * partition holds only some of it).
         */
        private Result<Void, ErrorDetails> raise(final Marks marks, final Batch batch, final Whole whole,
                final byte[] states) {
            IntFunction<Object> group = row -> ALL;
            if (keyed()) {
                final var key = Malformed.unwrap(keys(batch, true));
                group = key;
            }
            List<Object> values = null;
            if (plan.equal() != null) {
                final var value = Malformed.unwrap(values(batch, true));
                values = value;
            }
            final var hashed = hashed();
            final var pairs = new PhysicalHashJoin.Pairs();
            for (var i = 0; i < batch.rows(); i++) {
                final var g = group.apply(i);
                if (g == null) {
                    continue;
                }
                final var rows = marks.groups.get(g);
                if (!(whole != null ? whole.rows() : rows != null)) {
                    continue;
                }
                if (hashed) {
                    final byte state;
                    if (values == null) {
                        state = TRUE;
                    } else if (values.get(i) == null) {
                        state = NULL;
                    } else if (marks.values.contains(new Pair(g, values.get(i)))) {
                        state = TRUE;
                    } else if (whole != null ? whole.nulls() : marks.nulls.contains(g)) {
                        state = NULL;
                    } else {
                        state = FALSE;
                    }
                    states[i] = (byte) Math.max(states[i], state);
                    continue;
                }
                for (final var j : rows) {
                    pairs.add(i, j);
                    if (pairs.size() >= SIZE) {
                        Malformed.unwrap(settle(pairs, batch.columns(), marks.build.columns(), states));
                    }
                }
            }
            return settle(pairs, batch.columns(), marks.build.columns(), states);
        }

        /**
         * Raise {@code states} by the pairs in {@code pairs}, which it then clears: a pair the residual keeps counts
         * with the probe's value for it (TRUE without one). The pairs count against {@link EngineOptions#pairs}
         * first.
         */
        private Result<Void, ErrorDetails> settle(final PhysicalHashJoin.Pairs pairs, final List<Column> leftColumns,
                final List<Column> rightColumns, final byte[] states) {
            if (pairs.size() == 0) {
                return Result.ok(null);
            }
            compared += pairs.size();
            final var limit = plan.options().pairs();
            if (limit != null && compared > limit) {
                return Result.fail(Kind.LIMIT, "A join compared more than " + limit + " pairs against its ON "
                        + "condition (maxJoinPairs): add an equality between the inputs to the ON clause, or raise "
                        + "maxJoinPairs");
            }
            Malformed.unwrap(Deadline.check());
            final var l = pairs.lefts();
            final var r = pairs.rights();
            pairs.clear();
            final var width = leftColumns.size();
            final var columns = new ArrayList<Column>(reads.size());
            final var fields = new ArrayList<Field>(reads.size());
            for (final int index : reads) {
                columns.add(index < width ? Kernels.gather(leftColumns.get(index), l)
                        : Kernels.gather(rightColumns.get(index - width), r));
                fields.add(this.pairs.get(index));
            }
            final var batch = new Batch(columns, new Schema(fields), l.length);
            BoolMask kept = null;
            if (plan.residual() != null) {
                final var value = Malformed.unwrap(plan.residual().mask(batch));
                kept = value;
            }
            BoolMask values = null;
            if (plan.probe() != null) {
                final var value = Malformed.unwrap(plan.probe().mask(batch));
                values = value;
            }
            for (var k = 0; k < l.length; k++) {
                if (kept != null && !kept.isTrue(k)) {
                    continue;
                }
                final byte state = values == null || values.isTrue(k) ? TRUE : values.isNull(k) ? NULL : FALSE;
                states[l[k]] = (byte) Math.max(states[l[k]], state);
            }
            return Result.ok(null);
        }

        /**
         * Queue {@code batch} with its mark column from {@code states}.
         */
        private Result<Void, ErrorDetails> marked(final Batch batch, final byte[] states) {
            final var values = new ArrayList<Boolean>(states.length);
            for (final var state : states) {
                values.add(switch (state) {
                    case TRUE -> Boolean.TRUE;
                    case NULL -> null;
                    default -> Boolean.FALSE;
                });
            }
            return Kernels.values(plan.mark().name(), DataType.BOOLEAN, values).map(column -> {
                final var columns = new ArrayList<>(batch.columns());
                columns.add(column);
                tasks.add(new Batch(columns, schema, batch.rows()));
                return null;
            });
        }

        @Override
        public void close() {
            tasks.close("a mark join", left, right, spills, reservation, local);
        }

        /**
         * Each batch of a left stream with its mark from one build.
         */
        private final class Probe implements Tasks.Task {

            private final Marks marks;
            private final Codec.Reader stream;
            private final Whole whole;

            Probe(final Marks marks, final Codec.Reader stream, final Whole whole) {
                this.marks = marks;
                this.stream = stream;
                this.whole = whole;
            }

            @Override
            public Result<Boolean, ErrorDetails> step() {
                final var next = Malformed.unwrap(stream.next());
                if (next.isEmpty()) {
                    return Result.ok(true);
                }
                final var batch = next.get();
                final var states = new byte[batch.rows()];
                return raise(marks, batch, whole, states).then(ignored -> marked(batch, states))
                        .map(ignored -> false);
            }

            @Override
            public void close() {
                stream.close();
            }
        }

        /**
         * One pair of partitions. Marked in memory when its right side fits the partition
         * budget, else both sides partitioned again with a salted hash, and at the recursion cap marked in blocks.
         * Once marked, the partition's runs are deleted.
         */
        private final class Partition implements Tasks.Task {

            private final Run rights;
            private final Run lefts;
            private final int depth;
            private final Whole whole;
            private boolean waiting;

            Partition(final Run rights, final Run lefts, final int depth, final Whole whole) {
                this.rights = rights;
                this.lefts = lefts;
                this.depth = depth;
                this.whole = whole;
            }

            @Override
            public Result<Boolean, ErrorDetails> step() {
                if (waiting) {
                    local.release();
                    return spills.delete(rights).then(ignored -> spills.delete(lefts)).map(ignored -> true);
                }
                waiting = true;
                final var budget = plan.options().partition();
                final var block = new ArrayList<Batch>();
                final var bytes = new long[1];
                // The partition's right side is reserved from the shared pool while it is marked; a refusal
                // partitions it one level deeper, as the budget does.
                final var read = PhysicalHashJoin.Joiner.scan(rights, batch -> {
                    block.add(batch);
                    bytes[0] += batch.memory();
                    return Result.ok(bytes[0] <= budget && local.reserve(batch.memory()));
                });
                if (!(read instanceof Ok<Boolean, ErrorDetails>(var fits))) {
                    return read;
                }
                if (fits) {
                    final var marks = Malformed
                            .unwrap(PhysicalHashJoin.Joiner.whole(block, rights.schema()).then(Marker.this::build));
                    return lefts.read().map(reader -> {
                        tasks.push(new Probe(marks, reader, whole));
                        return false;
                    });
                }
                block.clear();
                local.release();
                if (depth >= Tasks.DEPTH) {
                    tasks.push(new Blocks(rights, lefts, whole));
                    return Result.ok(false);
                }
                return repartition();
            }

            /**
             * Partition both runs again by a hash salted with the next depth, and push the children's marks.
             */
            private Result<Boolean, ErrorDetails> repartition() {
                return tasks.repartition(spills, rights, (batch, parts, salt) -> route(batch, parts, false, salt),
                        lefts, (batch, parts, salt) -> route(batch, parts, true, salt), depth + 1,
                        (right, left) -> new Partition(right, left, depth + 1, whole));
            }

            @Override
            public void close() {
            }
        }

        /**
         * The marks of a partition whose right side does not fit even at the repartition cap (one hot group).
         * The right side is read in blocks of up to the partition budget, each left row's mark the
         * greatest over them, since a mark is an OR over the right rows; then the left side is read once more with
         * its marks, one batch a step. The marks take a byte per left row.
         */
        private final class Blocks implements Tasks.Task {

            private final Run rights;
            private final Run lefts;
            private final Whole whole;
            private final List<byte[]> states = new ArrayList<>();
            private Codec.Reader reader;
            private int ordinal;

            Blocks(final Run rights, final Run lefts, final Whole whole) {
                this.rights = rights;
                this.lefts = lefts;
                this.whole = whole;
            }

            @Override
            public Result<Boolean, ErrorDetails> step() {
                if (reader == null) {
                    Malformed.unwrap(mark());
                    final var value = Malformed.unwrap(lefts.read());
                    reader = value;
                }
                final var next = Malformed.unwrap(reader.next());
                if (next.isEmpty()) {
                    return Result.ok(true);
                }
                return marked(next.get(), states.get(ordinal++)).map(ignored -> false);
            }

            /**
             * Raise every left row's mark by each block of the right run.
             */
            private Result<Void, ErrorDetails> mark() {
                final var batches = new ArrayList<Batch>();
                final var bytes = new long[1];
                final var blocks = new int[1];
                final var budget = plan.options().partition();
                final var read = PhysicalHashJoin.Joiner.scan(rights, batch -> {
                    batches.add(batch);
                    bytes[0] += batch.memory();
                    if (bytes[0] > budget) {
                        Malformed.unwrap(block(batches));
                        blocks[0]++;
                        batches.clear();
                        bytes[0] = 0;
                    }
                    return Result.ok(true);
                });
                if (!read.ok()) {
                    return read.cast();
                }
                if (!batches.isEmpty() || blocks[0] == 0) {
                    return block(batches);
                }
                return Result.ok(null);
            }

            /**
             * Raise every left row's mark by the right rows of {@code batches}.
             */
            private Result<Void, ErrorDetails> block(final List<Batch> batches) {
                final var marks = Malformed
                        .unwrap(PhysicalHashJoin.Joiner.whole(batches, rights.schema()).then(Marker.this::build));
                final var count = new int[1];
                return PhysicalHashJoin.Joiner.scan(lefts, batch -> {
                    if (count[0] == states.size()) {
                        states.add(new byte[batch.rows()]);
                    }
                    return raise(marks, batch, whole, states.get(count[0]++)).map(ignored -> true);
                }).map(ignored -> null);
            }

            @Override
            public void close() {
                if (reader != null) {
                    reader.close();
                    reader = null;
                }
            }
        }

        /**
         * Mark each left batch by comparing it with every right row, the right side read again for each.
         * A row already TRUE is compared no further.
         */
        private final class Compare implements Tasks.Task {

            private final Side side;

            Compare(final Side side) {
                this.side = side;
            }

            @Override
            public Result<Boolean, ErrorDetails> step() {
                final var next = Malformed.unwrap(left.next());
                if (next.isEmpty()) {
                    return Result.ok(true);
                }
                final var batch = next.get();
                final var states = new byte[batch.rows()];
                final var reader = Malformed.unwrap(side.read());
                try {
                    while (true) {
                        final var other = Malformed.unwrap(reader.next());
                        if (other.isEmpty()) {
                            break;
                        }
                        final var rights = other.get();
                        final var pairs = new PhysicalHashJoin.Pairs();
                        for (var i = 0; i < batch.rows(); i++) {
                            if (states[i] == TRUE) {
                                continue;
                            }
                            for (var j = 0; j < rights.rows(); j++) {
                                pairs.add(i, j);
                                if (pairs.size() >= SIZE) {
                                    Malformed.unwrap(settle(pairs, batch.columns(), rights.columns(), states));
                                }
                            }
                        }
                        Malformed.unwrap(settle(pairs, batch.columns(), rights.columns(), states));
                    }
                } finally {
                    reader.close();
                }
                return marked(batch, states).map(ignored -> false);
            }

            @Override
            public void close() {
            }
        }
    }
}
