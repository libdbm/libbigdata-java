package org.libdbm.bigdata.sql.internal.physical;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.core.internal.Key;
import org.libdbm.bigdata.sql.EngineOptions;
import org.libdbm.bigdata.sql.internal.*;
import org.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import org.libdbm.bigdata.sql.internal.spill.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.function.IntFunction;
import java.util.function.Supplier;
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
        implements PhysicalPlan {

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
     * One piece of the mark join's work, done a step at a time.
     */
    private interface Task {

        /**
         * Do one unit of work: queue output batches, or push tasks that run before this one.
         *
         * @return true once this task is finished, or an Err that ends the join
         */
        Result<Boolean, ErrorDetails> step();

        /**
         * Close what the task holds open; idempotent.
         */
        void close();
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
     * A growing list of index pairs: a left row and a right row.
     */
    private static final class Pairs {

        private int[] left = new int[64];
        private int[] right = new int[64];
        private int size;

        void add(final int l, final int r) {
            if (size == left.length) {
                left = Arrays.copyOf(left, size * 2);
                right = Arrays.copyOf(right, size * 2);
            }
            left[size] = l;
            right[size] = r;
            size++;
        }
    }

    /**
     * The mark join's iterator. On the first pull it reads the right side and pushes the tasks that mark; each
     * pull then steps the task on top of the stack until a batch is queued.
     */
    private static final class Marker implements Operator {

        private static final Logger LOGGER = LoggerFactory.getLogger(Marker.class);

        private static final int SIZE = PhysicalTableScan.SIZE;
        // The partitions of a spill and of each re-partition, and how often a partition is partitioned again.
        private static final int FANOUT = 16;
        private static final int DEPTH = 6;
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
        private final ArrayDeque<Batch> queue = new ArrayDeque<>();
        private final ArrayDeque<Task> tasks = new ArrayDeque<>();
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
        private boolean started;
        private boolean done;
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
            final var checked = Deadline.check();
            if (!checked.ok()) {
                return checked.cast();
            }
            if (!started) {
                started = true;
                final var begun = start();
                if (!begun.ok()) {
                    return failed(begun);
                }
            }
            while (queue.isEmpty() && !done && !tasks.isEmpty()) {
                final var task = tasks.peek();
                final var stepped = task.step();
                if (!(stepped instanceof Ok<Boolean, ErrorDetails>(var finished))) {
                    return failed(stepped.cast());
                }
                if (finished) {
                    tasks.remove(task);
                    task.close();
                }
                final var deadline = Deadline.check();
                if (!deadline.ok()) {
                    return failed(deadline);
                }
            }
            return Result.ok(Optional.ofNullable(queue.poll()));
        }

        private Result<Optional<Batch>, ErrorDetails> failed(final Result<Void, ErrorDetails> failure) {
            done = true;
            queue.clear();
            return failure.cast();
        }

        /**
         * Read the right side and push the tasks that mark.
         */
        private Result<Void, ErrorDetails> start() {
            final var read = reads();
            if (!read.ok()) {
                return read;
            }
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
                final var pulled = right.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    break;
                }
                final var batch = next.get();
                if (!keyed() && batch.rows() > 0) {
                    rows = true;
                    if (!nulls) {
                        final var values = values(batch, false);
                        if (!(values instanceof Ok<List<Object>, ErrorDetails>(var found))) {
                            return values.cast();
                        }
                        nulls = found.contains(null);
                    }
                }
                if (rightParts == null) {
                    if (!reservation.over(bytes, batch.memory(), limit)) {
                        buffer.add(batch);
                        bytes += batch.memory();
                        continue;
                    }
                    rightParts = spills.open(FANOUT, Batch.schema(batch.columns(), right.schema()));
                    leftParts = spills.open(FANOUT, left.schema());
                    for (final var buffered : buffer) {
                        final var routed = route(buffered, rightParts, false, 0);
                        if (!routed.ok()) {
                            return routed;
                        }
                    }
                    // The buffered right rows are on disk now.
                    buffer.clear();
                    reservation.release();
                }
                final var routed = route(batch, rightParts, false, 0);
                if (!routed.ok()) {
                    return routed;
                }
            }
            final var whole = keyed() ? null : new Whole(rows, nulls);
            if (rightParts == null) {
                final var built = PhysicalHashJoin.Joiner.whole(buffer, right.schema()).then(this::build);
                if (!(built instanceof Ok<Marks, ErrorDetails>(var marks))) {
                    return built.cast();
                }
                tasks.push(new Probe(marks, new PhysicalHashJoin.Replay(List.of(), left), whole));
                return Result.ok(null);
            }
            while (true) {
                final var pulled = left.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    break;
                }
                final var routed = route(next.get(), leftParts, true, 0);
                if (!routed.ok()) {
                    return routed;
                }
            }
            final var finished = spills.finish(rightParts);
            if (!(finished instanceof Ok<List<Run>, ErrorDetails>(var rightRuns))) {
                return finished.cast();
            }
            final var probed = spills.finish(leftParts);
            if (!(probed instanceof Ok<List<Run>, ErrorDetails>(var leftRuns))) {
                return probed.cast();
            }
            for (var p = FANOUT - 1; p >= 0; p--) {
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
            final var keyed = part(batch, near);
            if (!(keyed instanceof Ok<IntFunction<Object>, ErrorDetails>(var key))) {
                return keyed.cast();
            }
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
                final var keyed = keys(build, false);
                if (!(keyed instanceof Ok<IntFunction<Object>, ErrorDetails>(var key))) {
                    return keyed.cast();
                }
                group = key;
            }
            List<Object> values = null;
            if (plan.equal() != null) {
                final var found = values(build, false);
                if (!(found instanceof Ok<List<Object>, ErrorDetails>(var value))) {
                    return found.cast();
                }
                values = value;
            }
            for (var j = 0; j < build.rows(); j++) {
                final var checked = Deadline.check(j);
                if (!checked.ok()) {
                    return checked.cast();
                }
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
                final var keyed = keys(batch, true);
                if (!(keyed instanceof Ok<IntFunction<Object>, ErrorDetails>(var key))) {
                    return keyed.cast();
                }
                group = key;
            }
            List<Object> values = null;
            if (plan.equal() != null) {
                final var found = values(batch, true);
                if (!(found instanceof Ok<List<Object>, ErrorDetails>(var value))) {
                    return found.cast();
                }
                values = value;
            }
            final var hashed = hashed();
            final var pairs = new Pairs();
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
                    if (pairs.size >= SIZE) {
                        final var settled = settle(pairs, batch.columns(), marks.build.columns(), states);
                        if (!settled.ok()) {
                            return settled;
                        }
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
        private Result<Void, ErrorDetails> settle(final Pairs pairs, final List<Column> leftColumns,
                                                  final List<Column> rightColumns, final byte[] states) {
            if (pairs.size == 0) {
                return Result.ok(null);
            }
            compared += pairs.size;
            final var limit = plan.options().pairs();
            if (limit != null && compared > limit) {
                return Result.fail(Kind.LIMIT, "A join compared more than " + limit + " pairs against its ON "
                        + "condition (maxJoinPairs): add an equality between the inputs to the ON clause, or raise "
                        + "maxJoinPairs");
            }
            final var checked = Deadline.check();
            if (!checked.ok()) {
                return checked;
            }
            final var l = Arrays.copyOf(pairs.left, pairs.size);
            final var r = Arrays.copyOf(pairs.right, pairs.size);
            pairs.size = 0;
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
                final var masked = plan.residual().mask(batch);
                if (!(masked instanceof Ok<BoolMask, ErrorDetails>(var value))) {
                    return masked.cast();
                }
                kept = value;
            }
            BoolMask values = null;
            if (plan.probe() != null) {
                final var masked = plan.probe().mask(batch);
                if (!(masked instanceof Ok<BoolMask, ErrorDetails>(var value))) {
                    return masked.cast();
                }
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
                queue.add(new Batch(columns, schema, batch.rows()));
                return null;
            });
        }

        @Override
        public void close() {
            final var steps = new ArrayList<Supplier<Result<Void, ErrorDetails>>>();
            for (final var task : List.copyOf(tasks)) {
                steps.add(() -> {
                    task.close();
                    return Result.ok(null);
                });
            }
            steps.add(() -> {
                left.close();
                return Result.ok(null);
            });
            steps.add(() -> {
                right.close();
                return Result.ok(null);
            });
            steps.add(() -> {
                reservation.release();
                local.release();
                return Result.ok(null);
            });
            steps.add(spills::release);
            final var released = Operator.release(steps);
            if (!released.ok()) {
                LOGGER.warn("Failed to remove a mark join's spill files: {}", released.error().message());
            }
            tasks.clear();
            queue.clear();
            done = true;
        }

        /**
         * Each batch of a left stream with its mark from one build.
         */
        private final class Probe implements Task {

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
                final var pulled = stream.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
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
        private final class Partition implements Task {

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
                    final var built = PhysicalHashJoin.Joiner.whole(block, rights.schema()).then(Marker.this::build);
                    if (!(built instanceof Ok<Marks, ErrorDetails>(var marks))) {
                        return built.cast();
                    }
                    return lefts.read().map(reader -> {
                        tasks.push(new Probe(marks, reader, whole));
                        return false;
                    });
                }
                block.clear();
                local.release();
                if (depth >= DEPTH) {
                    tasks.push(new Blocks(rights, lefts, whole));
                    return Result.ok(false);
                }
                return repartition();
            }

            /**
             * Partition both runs again by a hash salted with the next depth, and push the children's marks.
             */
            private Result<Boolean, ErrorDetails> repartition() {
                final var salt = depth + 1;
                final var righted = spills.open(FANOUT, rights.schema());
                final var routed = PhysicalHashJoin.Joiner.scan(rights, batch -> route(batch, righted, false, salt)
                        .map(ignored -> true));
                if (!routed.ok()) {
                    return routed;
                }
                final var lefted = spills.open(FANOUT, lefts.schema());
                final var probed = PhysicalHashJoin.Joiner.scan(lefts, batch -> route(batch, lefted, true, salt)
                        .map(ignored -> true));
                if (!probed.ok()) {
                    return probed;
                }
                final var built = spills.finish(righted);
                if (!(built instanceof Ok<List<Run>, ErrorDetails>(var rightRuns))) {
                    return built.cast();
                }
                final var finished = spills.finish(lefted);
                if (!(finished instanceof Ok<List<Run>, ErrorDetails>(var leftRuns))) {
                    return finished.cast();
                }
                for (var p = FANOUT - 1; p >= 0; p--) {
                    tasks.push(new Partition(rightRuns.get(p), leftRuns.get(p), salt, whole));
                }
                // The children hold every row now, so this partition's runs go at once.
                return spills.delete(rights).then(ignored -> spills.delete(lefts)).map(ignored -> true);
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
        private final class Blocks implements Task {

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
                    final var marked = mark();
                    if (!marked.ok()) {
                        return marked.cast();
                    }
                    final var opened = lefts.read();
                    if (!(opened instanceof Ok<Codec.Reader, ErrorDetails>(var value))) {
                        return opened.cast();
                    }
                    reader = value;
                }
                final var pulled = reader.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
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
                        final var marked = block(batches);
                        if (!marked.ok()) {
                            return marked.cast();
                        }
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
                final var built = PhysicalHashJoin.Joiner.whole(batches, rights.schema()).then(Marker.this::build);
                if (!(built instanceof Ok<Marks, ErrorDetails>(var marks))) {
                    return built.cast();
                }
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
        private final class Compare implements Task {

            private final Side side;

            Compare(final Side side) {
                this.side = side;
            }

            @Override
            public Result<Boolean, ErrorDetails> step() {
                final var pulled = left.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    return Result.ok(true);
                }
                final var batch = next.get();
                final var states = new byte[batch.rows()];
                final var opened = side.read();
                if (!(opened instanceof Ok<Codec.Reader, ErrorDetails>(var reader))) {
                    return opened.cast();
                }
                try {
                    while (true) {
                        final var read = reader.next();
                        if (!(read instanceof Ok<Optional<Batch>, ErrorDetails>(var other))) {
                            return read.cast();
                        }
                        if (other.isEmpty()) {
                            break;
                        }
                        final var rights = other.get();
                        final var pairs = new Pairs();
                        for (var i = 0; i < batch.rows(); i++) {
                            if (states[i] == TRUE) {
                                continue;
                            }
                            for (var j = 0; j < rights.rows(); j++) {
                                pairs.add(i, j);
                                if (pairs.size >= SIZE) {
                                    final var settled = settle(pairs, batch.columns(), rights.columns(), states);
                                    if (!settled.ok()) {
                                        return settled.cast();
                                    }
                                }
                            }
                        }
                        final var settled = settle(pairs, batch.columns(), rights.columns(), states);
                        if (!settled.ok()) {
                            return settled.cast();
                        }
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
