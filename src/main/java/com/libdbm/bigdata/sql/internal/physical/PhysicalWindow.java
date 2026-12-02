package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.*;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.*;
import com.libdbm.bigdata.sql.internal.Runner.Scope;
import com.libdbm.bigdata.sql.internal.expression.Builtin;
import com.libdbm.bigdata.sql.internal.expression.PhysicalAggregateExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.spill.Codec;
import com.libdbm.bigdata.sql.internal.spill.Rows;
import com.libdbm.bigdata.sql.internal.spill.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigInteger;
import java.util.*;
import java.util.function.IntPredicate;
import java.util.function.Supplier;

/**
 * Window functions. Its input is sorted by the partition keys then the order keys (by a {@link PhysicalSort} below),
 * and each row is emitted once with a column per call. The operator reads the sorted stream, starts a new partition
 * when the partition keys change (two NULLs are one partition, as in DuckDB), and evaluates each call over the
 * partition in hand, its peer groups (rows with equal order keys) found the same way.
 *
 * @param input      the rows, sorted by {@code partitions} then {@code orders}
 * @param partitions the PARTITION BY keys, empty for one partition
 * @param orders     the ORDER BY keys, empty for none
 * @param calls      the window calls, in order
 * @param options    the engine's settings
 */
public record PhysicalWindow(PhysicalPlan input, List<PhysicalExpression> partitions, List<PhysicalSort.Key> orders,
                             List<Call> calls, EngineOptions options) implements PhysicalPlan {

    private static final Logger LOGGER = LoggerFactory.getLogger(PhysicalWindow.class);

    /**
     * The rows gathered into one output batch: one partition can be one row.
     */
    private static final int SIZE = PhysicalTableScan.SIZE;

    /**
     * The value functions, which read the partition in hand.
     */
    private static final Set<String> VALUES = Set.of("LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE");

    /**
     * Checks the components and copies the lists.
     *
     * @param input      the rows
     * @param partitions the PARTITION BY keys
     * @param orders     the ORDER BY keys
     * @param calls      the window calls
     * @param options    the engine's settings
     */
    public PhysicalWindow {
        Objects.requireNonNull(input, "input");
        partitions = List.copyOf(partitions);
        orders = List.copyOf(orders);
        calls = List.copyOf(calls);
        Objects.requireNonNull(options, "options");
    }

    /**
     * NTILE's bucket (from 1) of the row at {@code index} of {@code size} in {@code buckets}.
     * The first {@code size % buckets} buckets hold one row more.
     */
    static long bucket(final long index, final long size, final long buckets) {
        final var rows = size / buckets;
        final var larger = size % buckets;
        if (rows == 0) {
            return index + 1;
        }
        final var cut = larger * (rows + 1);
        return index < cut ? index / (rows + 1) + 1 : (index - cut) / rows + larger + 1;
    }

    /**
     * Whether a partition of {@code count} rows and {@code bytes} bytes may be read whole: within
     * {@code maxMaterializedRows} and {@code maxMaterializedBytes}.
     */
    private static Result<Void, ErrorDetails> capped(final EngineOptions options, final long count,
                                                     final long bytes) {
        return Limits.enforce(count, bytes, options.maxMaterializedRows(), options.maxMaterializedBytes() == null
                ? Limits.BYTES : options.maxMaterializedBytes(), "window partition");
    }

    @Override
    public Schema schema() {
        final var fields = new ArrayList<>(input.schema().fields());
        calls.forEach(call -> fields.add(call.field()));
        return new Schema(fields, input.schema().metadata());
    }

    @Override
    public OptionalLong estimate() {
        return input.estimate();
    }

    @Override
    public Operator execute() {
        return new Windower(input.execute(), this);
    }

    /**
     * One window call: {@code function} over {@code arguments} in {@code frame}, emitted as {@code name} of the type
     * {@code signature} gives.
     *
     * @param function  the function's name, upper case
     * @param arguments the arguments
     * @param frame     the frame
     * @param name      the output column's name
     * @param signature the output's type, with its decimal precision and scale
     * @param aggregate the aggregate the call is, its accumulators those of GROUP BY; null for a call that is none
     * @param low       the frame's RANGE start: each row's order key and bound value, in one type; null for none
     * @param high      the frame's RANGE end, as {@code low}; null for none
     */
    public record Call(String function, List<PhysicalExpression> arguments, Frame frame, String name,
                       Builtin.Signature signature, PhysicalAggregateExpression aggregate, Range low, Range high) {

        /**
         * Checks the components and copies the arguments.
         *
         * @param function  the function
         * @param arguments the arguments
         * @param frame     the frame
         * @param name      the column's name
         * @param signature the output's type
         * @param aggregate the aggregate, or null
         * @param low       the RANGE start, or null
         * @param high      the RANGE end, or null
         */
        public Call {
            Objects.requireNonNull(function, "function");
            arguments = List.copyOf(arguments);
            Objects.requireNonNull(frame, "frame");
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(signature, "signature");
        }

        /**
         * Whether the call is an aggregate over the whole partition.
         *
         * @return true for an aggregate from UNBOUNDED PRECEDING to UNBOUNDED FOLLOWING
         */
        public boolean whole() {
            return aggregate != null && frame.start() == LogicalPlan.Window.Bound.UNBOUNDED_PRECEDING
                    && frame.end() == LogicalPlan.Window.Bound.UNBOUNDED_FOLLOWING;
        }

        /**
         * Whether the call is an aggregate over the rows up to the current one (or its last peer, for RANGE), which
         * a running accumulator gives.
         *
         * @return true for an aggregate from UNBOUNDED PRECEDING to CURRENT ROW
         */
        public boolean running() {
            return aggregate != null && frame.start() == LogicalPlan.Window.Bound.UNBOUNDED_PRECEDING
                    && frame.end() == LogicalPlan.Window.Bound.CURRENT;
        }

        /**
         * Whether the call needs the partition in hand: a value function, or an aggregate over any other frame.
         *
         * @return true for LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE or an aggregate over another frame
         */
        public boolean general() {
            return VALUES.contains(function) || aggregate != null && !whole() && !running();
        }

        /**
         * The output column's field, under the window scope.
         *
         * @return the field
         */
        public Field field() {
            return Field.of(name, signature.type(), true).withQualifier(LogicalPlan.Window.SCOPE)
                    .withDecimal(signature.precision(), signature.scale());
        }
    }

    /**
     * A frame with its offsets read, each offset a number or null.
     *
     * @param rows   true for ROWS, false for RANGE
     * @param start  where the frame begins
     * @param before the start's offset (a whole number for ROWS), or null for none or an INTERVAL
     * @param end    where the frame ends
     * @param after  the end's offset, or null for none or an INTERVAL
     */
    public record Frame(boolean rows, LogicalPlan.Window.Bound start, Number before, LogicalPlan.Window.Bound end,
                        Number after) {

        /**
         * Checks the bounds.
         *
         * @param rows   true for ROWS
         * @param start  the start
         * @param before the start's offset
         * @param end    the end
         * @param after  the end's offset
         */
        public Frame {
            Objects.requireNonNull(start, "start");
            Objects.requireNonNull(end, "end");
        }
    }

    /**
     * One bound of a RANGE frame with an offset: each row's order key and bound value, in one type.
     *
     * @param key   the order key
     * @param value the bound, the key minus or plus the offset
     */
    public record Range(PhysicalExpression key, PhysicalExpression value) {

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

    /**
     * The window's iterator: reads the sorted input, holds the rows of the partition in hand, and when it ends
     * evaluates every call over it and queues the partition's rows with their values, gathered into batches of
     * {@link #SIZE} rows. A partition held in memory is evaluated whole; one past the partition budget is in a spill
     * run, and a {@link Streamed} reads it, the input after it waiting until its rows are out.
     */
    private static final class Windower implements Operator {

        private final Operator input;
        private final PhysicalWindow plan;
        private final Schema schema;
        // The spill session and the memory budget in force when the window was built, as a stream reads its
        // batches outside them: each partition and peer group is made under them.
        private final Scope scope = Scope.current();
        // The spill session; null when spilling is off, so a partition stays in memory.
        private final Session session;
        // The partitions emitted and not yet returned, and their rows.
        private final List<Batch> ready = new ArrayList<>();
        private final List<PhysicalSort.Key> keys;
        // The partition in hand.
        private Rows partition;
        // The spilled partition being emitted, and the input read past its end, waiting.
        private Streamed streamed;
        private Batch rest;
        private int waiting;
        // The partition keys of the last row read, which the next batch's first row is compared with.
        private List<Column> last;
        private long rows;
        private boolean done;

        Windower(final Operator input, final PhysicalWindow plan) {
            this.input = input;
            this.plan = plan;
            this.schema = plan.schema();
            this.session = plan.options().spills() ? scope.session() : null;
            this.partition = rows();
            this.keys = plan.partitions().stream().map(key -> new PhysicalSort.Key(key, true, false)).toList();
        }

        /**
         * Whether each row of a batch, its key {@code columns} under {@code keys}, starts a partition or a peer
         * group: its key differs from the row's before, which for the first row is {@code last}, the key of the last
         * row read before the batch, or null at the start. The keys compare on their typed parts ({@link Ordering}),
         * the comparators made once for the batch; the path is noted for the first batch, which has no last key.
         */
        private static IntPredicate breaks(final List<PhysicalSort.Key> keys, final List<Column> last,
                                           final List<Column> columns) {
            final var parts = Ordering.parts(columns);
            if (last == null) {
                final var boxed = Ordering.boxed(parts);
                Choice.note("window", boxed == null, boxed == null ? "typed comparators" : boxed);
            }
            final var same = Ordering.rows(keys, parts, parts);
            final var first = last == null ? null : Ordering.rows(keys, Ordering.parts(last), parts);
            return i -> i == 0 ? first != null && first.applyAsInt(0, 0) != 0 : same.applyAsInt(i - 1, i) != 0;
        }

        /**
         * Row {@code i} of each of {@code columns}: the key the next row read is compared with.
         */
        private static List<Column> tail(final List<Column> columns, final int i) {
            return columns.stream().map(column -> column.slice(i, i + 1)).toList();
        }

        /**
         * Empty rows of the input, spilling past the partition budget and reserving from the window's budget.
         */
        private Rows rows() {
            return scope.run(() -> Rows.of(plan.input().schema(), session, session == null ? Long.MAX_VALUE
                    : plan.options().partition()));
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
            while (waiting < SIZE) {
                if (streamed != null) {
                    final var produced = streamed.next();
                    if (!(produced instanceof Ok<Optional<Batch>, ErrorDetails>(var batch))) {
                        return produced;
                    }
                    if (batch.isPresent()) {
                        ready.add(batch.get());
                        waiting += batch.get().rows();
                        continue;
                    }
                    final var released = streamed.close();
                    streamed = null;
                    if (!released.ok()) {
                        return released.cast();
                    }
                    continue;
                }
                if (done) {
                    break;
                }
                final Result<Optional<Batch>, ErrorDetails> pulled;
                if (rest != null) {
                    pulled = Result.ok(Optional.of(rest));
                    rest = null;
                } else {
                    pulled = input.next();
                }
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled;
                }
                if (next.isEmpty()) {
                    done = true;
                    final var emitted = emit();
                    if (!emitted.ok()) {
                        return emitted.cast();
                    }
                    continue;
                }
                final var read = read(next.get());
                if (!read.ok()) {
                    return read.cast();
                }
            }
            if (ready.isEmpty()) {
                return Result.ok(Optional.empty());
            }
            final var out = ready.size() == 1 ? Result.<Batch, ErrorDetails>ok(ready.getFirst())
                    : Batch.concat(ready, schema);
            ready.clear();
            waiting = 0;
            return out.map(Optional::of);
        }

        /**
         * Add {@code batch}'s rows to the partition in hand, emitting each partition that ends in it. When one that
         * ends is spilled, the rest of the batch waits until its rows are out.
         */
        private Result<Void, ErrorDetails> read(final Batch batch) {
            final var n = batch.rows();
            if (n == 0) {
                return Result.ok(null);
            }
            final var evaluated = PhysicalSort.evaluate(keys, batch);
            if (!(evaluated instanceof Ok<List<Column>, ErrorDetails>(var columns))) {
                return evaluated.cast();
            }
            final var starts = breaks(keys, last, columns);
            var from = 0;
            for (var i = 0; i < n; i++) {
                final var deadline = Deadline.check(++rows);
                if (!deadline.ok()) {
                    return deadline;
                }
                if (!starts.test(i)) {
                    continue;
                }
                if (i > from) {
                    final var held = partition.add(batch.slice(from, i));
                    if (!held.ok()) {
                        return held;
                    }
                }
                final var emitted = emit();
                if (!emitted.ok()) {
                    return emitted;
                }
                if (streamed != null) {
                    rest = batch.slice(i, n);
                    if (i > 0) {
                        last = tail(columns, i - 1);
                    }
                    return Result.ok(null);
                }
                from = i;
            }
            final var held = partition.add(batch.slice(from, n));
            if (!held.ok()) {
                return held;
            }
            last = tail(columns, n - 1);
            return Result.ok(null);
        }

        /**
         * Evaluate every call over the partition in hand and queue its rows with their values; a spilled partition
         * is handed to a {@link Streamed}, which owns its rows from here on. The general calls read the partition
         * within the materialization caps.
         */
        private Result<Void, ErrorDetails> emit() {
            if (partition.empty()) {
                return Result.ok(null);
            }
            final var held = partition;
            partition = rows();
            if (held.spilled()) {
                streamed = new Streamed(plan, held, this::rows);
                return Result.ok(null);
            }
            final var batches = held.batches();
            final var capped = plan.calls().stream().anyMatch(Call::general) ? capped(plan.options(), held.count(),
                    batches.stream().mapToLong(Batch::memory).sum()) : Result.<Void, ErrorDetails>ok(null);
            final var merged = !capped.ok() ? capped.<Batch>cast() : batches.size() == 1
                    ? Result.<Batch, ErrorDetails>ok(batches.getFirst()) : Batch.concat(batches,
                    batches.getFirst().schema());
            final var evaluated = merged.then(all -> new Partition(plan, all).evaluate());
            final var released = held.release();
            if (!(evaluated instanceof Ok<Batch, ErrorDetails>(var out))) {
                return evaluated.cast();
            }
            if (!released.ok()) {
                return released;
            }
            ready.add(out);
            waiting += out.rows();
            return Result.ok(null);
        }

        @Override
        public void close() {
            ready.clear();
            rest = null;
            final var open = streamed;
            final var held = partition;
            streamed = null;
            final var released = Operator.release(List.of(() -> {
                input.close();
                return Result.ok(null);
            }, () -> open == null ? Result.ok(null) : open.close(), held::release));
            if (!released.ok()) {
                LOGGER.warn("Failed to remove a window's spill files: {}", released.error().message());
            }
        }
    }

    /**
     * A spilled partition's rows with their values, a batch at a time. A first pass gives the whole-partition
     * aggregates; the general calls read the partition back whole, within the materialization caps; then each peer
     * group is gathered in rows of its own (spilled past the budget, never LIMIT) and emitted, read twice when a RANGE
     * running aggregate must see the whole group first.
     */
    private static final class Streamed {

        private final PhysicalWindow plan;
        private final Rows partition;
        // Empty rows for a peer group, made as the window's partitions are.
        private final Supplier<Rows> rows;
        private final List<Call> calls;
        private final Accumulator.Budget budget;
        // Each whole-partition aggregate's value, each general call's values and each running call's accumulator,
        // by the call's index; each NTILE's bucket count once read.
        private final Object[] whole;
        private final List<List<Object>> general;
        private final Accumulator[] running;
        private final Long[] buckets;
        private final Object[] ranged;
        // The rows before the peer group in hand, those of it emitted and the groups before it.
        private long before;
        private long emitted;
        private long groups;
        // The partition read by peer groups: its reader, the batch read past a group's end, the last order key.
        private Codec.Reader reader;
        private Batch rest;
        private List<Column> last;
        private Rows group;
        // The group in hand being emitted, its size and its RANGE running values.
        private Codec.Reader members;
        private long peers;
        private boolean prepared;
        private boolean finished;
        private long counted;

        Streamed(final PhysicalWindow plan, final Rows partition, final Supplier<Rows> rows) {
            this.plan = plan;
            this.partition = partition;
            this.rows = rows;
            this.calls = plan.calls();
            final var options = plan.options();
            this.budget = new Accumulator.Budget(options.rows(), options.spills() ? options.partition()
                    : Long.MAX_VALUE);
            this.whole = new Object[calls.size()];
            this.general = new ArrayList<>(Collections.nCopies(calls.size(), null));
            this.running = new Accumulator[calls.size()];
            this.buckets = new Long[calls.size()];
            this.ranged = new Object[calls.size()];
        }

        /**
         * {@code call}'s arguments over {@code batch}.
         */
        private static Result<List<Column>, ErrorDetails> arguments(final Call call, final Batch batch) {
            final var columns = new ArrayList<Column>(call.arguments().size());
            for (final var argument : call.arguments()) {
                final var column = argument.column(batch);
                if (!(column instanceof Ok<Column, ErrorDetails>(var value))) {
                    return column.cast();
                }
                columns.add(value);
            }
            return Result.ok(columns);
        }

        /**
         * The next batch of the partition's rows with their values, empty at its end.
         */
        Result<Optional<Batch>, ErrorDetails> next() {
            if (!prepared) {
                prepared = true;
                final var ready = prepare();
                if (!ready.ok()) {
                    return ready.cast();
                }
            }
            while (true) {
                if (members != null) {
                    final var pulled = members.next();
                    if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var batch))) {
                        return pulled;
                    }
                    if (batch.isPresent()) {
                        return output(batch.get()).map(Optional::of);
                    }
                    members.close();
                    members = null;
                    before += peers;
                    emitted = 0;
                    groups++;
                    if (group != null) {
                        final var released = group.release();
                        group = rows.get();
                        if (!released.ok()) {
                            return released.cast();
                        }
                    }
                    continue;
                }
                if (finished) {
                    return Result.ok(Optional.empty());
                }
                final var grouped = gather();
                if (!grouped.ok()) {
                    return grouped.cast();
                }
            }
        }

        /**
         * The whole-partition aggregates, the general calls' values, the running accumulators and the reader.
         */
        private Result<Void, ErrorDetails> prepare() {
            final var totals = new Accumulator[calls.size()];
            var any = false;
            for (var i = 0; i < calls.size(); i++) {
                final var call = calls.get(i);
                if (call.whole()) {
                    totals[i] = Accumulator.of(call.aggregate(), budget);
                    any = true;
                }
                if (call.running()) {
                    running[i] = Accumulator.of(call.aggregate(), budget);
                }
            }
            if (any) {
                final var fed = feed(partition, totals);
                if (!fed.ok()) {
                    return fed;
                }
                for (var i = 0; i < calls.size(); i++) {
                    if (totals[i] != null) {
                        final var result = Partition.result(totals[i], budget);
                        if (!(result instanceof Ok<Object, ErrorDetails>(var value))) {
                            return result.cast();
                        }
                        whole[i] = value;
                    }
                }
            }
            if (calls.stream().anyMatch(Call::general)) {
                final var materialized = materialized();
                if (!(materialized instanceof Ok<Batch, ErrorDetails>(var all))) {
                    return materialized.cast();
                }
                final var held = new Partition(plan, all);
                final var peered = held.peers();
                if (!peered.ok()) {
                    return peered;
                }
                for (var i = 0; i < calls.size(); i++) {
                    if (calls.get(i).general()) {
                        final var values = held.values(calls.get(i));
                        if (!(values instanceof Ok<List<Object>, ErrorDetails>(var list))) {
                            return values.cast();
                        }
                        general.set(i, list);
                    }
                }
            }
            // Without an ORDER BY the partition is one peer group.
            if (plan.orders().isEmpty()) {
                finished = true;
                return start(partition);
            }
            group = rows.get();
            final var opened = partition.read();
            if (!(opened instanceof Ok<Codec.Reader, ErrorDetails>(var value))) {
                return opened.cast();
            }
            reader = value;
            return Result.ok(null);
        }

        /**
         * Feed every row of {@code rows} to each of {@code accumulators} that is not null, by its call.
         */
        private Result<Void, ErrorDetails> feed(final Rows rows, final Accumulator[] accumulators) {
            final var opened = rows.read();
            if (!(opened instanceof Ok<Codec.Reader, ErrorDetails>(var source))) {
                return opened.cast();
            }
            try (source) {
                while (true) {
                    final var pulled = source.next();
                    if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                        return pulled.cast();
                    }
                    if (next.isEmpty()) {
                        return Result.ok(null);
                    }
                    final var batch = next.get();
                    for (var i = 0; i < calls.size(); i++) {
                        if (accumulators[i] == null) {
                            continue;
                        }
                        final var arguments = arguments(calls.get(i), batch);
                        if (!(arguments instanceof Ok<List<Column>, ErrorDetails>(var columns))) {
                            return arguments.cast();
                        }
                        Partition.feed(accumulators[i], columns, 0, batch.rows());
                    }
                    final var deadline = deadline(batch.rows());
                    if (!deadline.ok()) {
                        return deadline;
                    }
                }
            }
        }

        /**
         * The partition as one batch, read back from its run within the materialization caps.
         */
        private Result<Batch, ErrorDetails> materialized() {
            final var opened = partition.read();
            if (!(opened instanceof Ok<Codec.Reader, ErrorDetails>(var source))) {
                return opened.cast();
            }
            final var batches = new ArrayList<Batch>();
            var count = 0L;
            var bytes = 0L;
            try (source) {
                while (true) {
                    final var pulled = source.next();
                    if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                        return pulled.cast();
                    }
                    if (next.isEmpty()) {
                        break;
                    }
                    count += next.get().rows();
                    bytes += next.get().memory();
                    final var capped = capped(plan.options(), count, bytes);
                    if (!capped.ok()) {
                        return capped.cast();
                    }
                    batches.add(next.get());
                }
            }
            return Batch.concat(batches, plan.input().schema());
        }

        /**
         * Read the partition until a peer group is complete, and start emitting it; at the partition's end, start
         * the last group and finish.
         */
        private Result<Void, ErrorDetails> gather() {
            while (true) {
                final Batch batch;
                if (rest != null) {
                    batch = rest;
                    rest = null;
                } else {
                    final var pulled = reader.next();
                    if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                        return pulled.cast();
                    }
                    if (next.isEmpty()) {
                        finished = true;
                        return group.empty() ? Result.ok(null) : start(group);
                    }
                    batch = next.get();
                }
                final var n = batch.rows();
                final var evaluated = PhysicalSort.evaluate(plan.orders(), batch);
                if (!(evaluated instanceof Ok<List<Column>, ErrorDetails>(var keys))) {
                    return evaluated.cast();
                }
                final var starts = Windower.breaks(plan.orders(), last, keys);
                var from = 0;
                for (var i = 0; i < n; i++) {
                    final var deadline = deadline(1);
                    if (!deadline.ok()) {
                        return deadline;
                    }
                    if (!starts.test(i)) {
                        continue;
                    }
                    if (i > from) {
                        final var added = group.add(batch.slice(from, i));
                        if (!added.ok()) {
                            return added;
                        }
                    }
                    if (!group.empty()) {
                        rest = batch.slice(i, n);
                        if (i > 0) {
                            last = Windower.tail(keys, i - 1);
                        }
                        return start(group);
                    }
                    from = i;
                }
                final var added = group.add(batch.slice(from, n));
                if (!added.ok()) {
                    return added;
                }
                if (n > 0) {
                    last = Windower.tail(keys, n - 1);
                }
            }
        }

        /**
         * Start emitting the peer group {@code rows}: a RANGE running frame ends at the group's last row, so every
         * peer sees the whole group, which is fed before any of them is emitted.
         */
        private Result<Void, ErrorDetails> start(final Rows rows) {
            peers = rows.count();
            final var fed = new Accumulator[calls.size()];
            var any = false;
            for (var i = 0; i < calls.size(); i++) {
                if (calls.get(i).running() && !calls.get(i).frame().rows()) {
                    fed[i] = running[i];
                    any = true;
                }
            }
            if (any) {
                final var done = feed(rows, fed);
                if (!done.ok()) {
                    return done;
                }
                for (var i = 0; i < calls.size(); i++) {
                    if (fed[i] != null) {
                        final var result = Partition.result(fed[i], budget);
                        if (!(result instanceof Ok<Object, ErrorDetails>(var value))) {
                            return result.cast();
                        }
                        ranged[i] = value;
                    }
                }
            }
            final var opened = rows.read();
            if (!(opened instanceof Ok<Codec.Reader, ErrorDetails>(var value))) {
                return opened.cast();
            }
            members = value;
            return Result.ok(null);
        }

        /**
         * {@code batch}, rows of the group in hand, with a column per call.
         */
        private Result<Batch, ErrorDetails> output(final Batch batch) {
            final var n = batch.rows();
            final var size = partition.count();
            final var rank = before + 1;
            final var columns = new ArrayList<>(batch.columns());
            for (var i = 0; i < calls.size(); i++) {
                final var call = calls.get(i);
                final var out = new Object[n];
                final var at = before + emitted;
                switch (call.function()) {
                    case "ROW_NUMBER" -> Arrays.setAll(out, r -> at + r + 1);
                    case "RANK" -> Arrays.fill(out, rank);
                    case "DENSE_RANK" -> Arrays.fill(out, groups + 1);
                    case "PERCENT_RANK" -> Arrays.fill(out, size > 1 ? (double) (rank - 1) / (size - 1) : 0.0);
                    case "CUME_DIST" -> Arrays.fill(out, (double) (before + peers) / size);
                    case "NTILE" -> {
                        final var counted = ntile(i, batch);
                        if (!(counted instanceof Ok<Long, ErrorDetails>(var count))) {
                            return counted.cast();
                        }
                        Arrays.setAll(out, r -> bucket(at + r, size, count));
                    }
                    default -> {
                        if (general.get(i) != null) {
                            final var values = general.get(i);
                            Arrays.setAll(out, r -> values.get((int) (at + r)));
                        } else if (call.whole()) {
                            Arrays.fill(out, whole[i]);
                        } else if (!call.frame().rows()) {
                            Arrays.fill(out, ranged[i]);
                        } else {
                            // A ROWS running frame: each row sees itself and those before.
                            final var arguments = arguments(call, batch);
                            if (!(arguments instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                                return arguments.cast();
                            }
                            for (var r = 0; r < n; r++) {
                                Partition.feed(running[i], values, r, r + 1);
                                final var result = Partition.result(running[i], budget);
                                if (!(result instanceof Ok<Object, ErrorDetails>(var value))) {
                                    return result.cast();
                                }
                                out[r] = value;
                            }
                        }
                    }
                }
                final var column = Kernels.values(call.name(), call.signature().type(), Arrays.asList(out));
                if (!(column instanceof Ok<Column, ErrorDetails>(var value))) {
                    return column.cast();
                }
                columns.add(value);
            }
            emitted += n;
            return Result.ok(new Batch(columns, plan.schema(), n));
        }

        /**
         * Call {@code i}'s NTILE bucket count, read from the partition's first row.
         */
        private Result<Long, ErrorDetails> ntile(final int i, final Batch batch) {
            if (buckets[i] == null) {
                final var column = calls.get(i).arguments().getFirst().column(batch.slice(0, 1));
                if (!(column instanceof Ok<Column, ErrorDetails>(var value))) {
                    return column.cast();
                }
                final var count = value.value(0);
                if (!(count instanceof Long number) || number <= 0) {
                    return Result.fail(Kind.INVALID, "NTILE takes a number of buckets above 0, not " + count);
                }
                buckets[i] = number;
            }
            return Result.ok(buckets[i]);
        }

        /**
         * The deadline, checked once every {@code 65,536} rows read.
         */
        private Result<Void, ErrorDetails> deadline(final long read) {
            final var before = counted;
            counted += read;
            return (before >>> 16) != (counted >>> 16) ? Deadline.check() : Result.ok(null);
        }

        /**
         * Drop the readers, the group in hand and the partition, with their spill files.
         */
        Result<Void, ErrorDetails> close() {
            final var open = reader;
            final var emitting = members;
            final var held = group;
            reader = null;
            members = null;
            group = null;
            return Operator.release(List.of(() -> {
                if (open != null) {
                    open.close();
                }
                return Result.ok(null);
            }, () -> {
                if (emitting != null) {
                    emitting.close();
                }
                return Result.ok(null);
            }, () -> held == null ? Result.ok(null) : held.release(), partition::release));
        }
    }

    /**
     * One partition in hand, {@code all}, and its peer groups: for each row the first and last row of its group and
     * the number of groups before it.
     */
    private static final class Partition {

        private final PhysicalWindow plan;
        private final Batch all;
        private final int size;
        private final int[] first;
        private final int[] last;
        private final int[] groups;

        Partition(final PhysicalWindow plan, final Batch all) {
            this.plan = plan;
            this.all = all;
            this.size = all.rows();
            this.first = new int[size];
            this.last = new int[size];
            this.groups = new int[size];
        }

        /**
         * The decimal scale of {@code expression}, 0 when it has none.
         */
        private static int scale(final PhysicalExpression expression) {
            return expression.scale() == null ? 0 : expression.scale();
        }

        /**
         * The first row of the run whose key is past row {@code i}'s bound the frame's way (at or after it for a
         * start, after it for an end), keys and bound compared in their one type.
         */
        private static int search(final List<Column> range, final int i, final boolean start,
                                  final boolean ascending, final int[] run) {
            final var keys = range.getFirst();
            final var target = range.get(1).value(i);
            var a = run[0];
            var b = run[1] + 1;
            while (a < b) {
                final var m = (a + b) >>> 1;
                final var sign = Kernels.compare(keys.value(m), target);
                final var before = ascending ? start ? sign < 0 : sign <= 0 : start ? sign > 0 : sign >= 0;
                if (before) {
                    a = m + 1;
                } else {
                    b = m;
                }
            }
            return a;
        }

        /**
         * The accumulator's result, or the budget's failure, its held values checked for each call.
         */
        private static Result<Object, ErrorDetails> result(final Accumulator accumulator,
                                                           final Accumulator.Budget budget) {
            final var checked = budget.check();
            return checked.ok() ? accumulator.result() : checked.cast();
        }

        /**
         * Feed rows {@code from} to {@code to} of {@code columns} to {@code accumulator}: the first the value, the rest
         * its extras. With no argument (COUNT(*)) each row is a null.
         */
        private static void feed(final Accumulator accumulator, final List<Column> columns, final int from,
                                 final int to) {
            for (var r = from; r < to; r++) {
                if (columns.size() <= 1) {
                    accumulator.add(columns.isEmpty() ? null : columns.getFirst().value(r));
                    continue;
                }
                final var extras = new ArrayList<Object>(columns.size() - 1);
                for (final var column : columns.subList(1, columns.size())) {
                    extras.add(column.value(r));
                }
                accumulator.add(columns.getFirst().value(r), extras);
            }
        }

        /**
         * The partition's rows with a column per call, or the first Err of a call.
         */
        Result<Batch, ErrorDetails> evaluate() {
            final var peers = peers();
            if (!peers.ok()) {
                return peers.cast();
            }
            final var columns = new ArrayList<>(all.columns());
            for (final var call : plan.calls()) {
                final var values = values(call);
                if (!(values instanceof Ok<List<Object>, ErrorDetails>(var list))) {
                    return values.cast();
                }
                final var column = Kernels.values(call.name(), call.signature().type(), list);
                if (!(column instanceof Ok<Column, ErrorDetails>(var value))) {
                    return column.cast();
                }
                columns.add(value);
            }
            return Result.ok(new Batch(columns, plan.schema(), size));
        }

        /**
         * Find the peer groups: rows with equal order keys, the whole partition without an ORDER BY.
         */
        private Result<Void, ErrorDetails> peers() {
            final var evaluated = PhysicalSort.evaluate(plan.orders(), all);
            if (!(evaluated instanceof Ok<List<Column>, ErrorDetails>(var keys))) {
                return evaluated.cast();
            }
            final var parts = Ordering.parts(keys);
            final var order = Ordering.rows(plan.orders(), parts, parts);
            for (var i = 0; i < size; i++) {
                final var broken = i == 0 || order.applyAsInt(i - 1, i) != 0;
                first[i] = broken ? i : first[i - 1];
                groups[i] = i == 0 ? 0 : groups[i - 1] + (broken ? 1 : 0);
            }
            for (var i = size - 1; i >= 0; i--) {
                last[i] = i < size - 1 && first[i + 1] == first[i] ? last[i + 1] : i;
            }
            return Result.ok(null);
        }

        /**
         * {@code call}'s value for each row of the partition.
         */
        private Result<List<Object>, ErrorDetails> values(final Call call) {
            final var out = new Object[size];
            switch (call.function()) {
                case "ROW_NUMBER" -> Arrays.setAll(out, i -> (long) i + 1);
                case "RANK" -> Arrays.setAll(out, i -> (long) first[i] + 1);
                case "DENSE_RANK" -> Arrays.setAll(out, i -> (long) groups[i] + 1);
                case "PERCENT_RANK" -> Arrays.setAll(out, i -> size > 1 ? (double) first[i] / (size - 1) : 0.0);
                case "CUME_DIST" -> Arrays.setAll(out, i -> (double) (last[i] + 1) / size);
                case "NTILE" -> {
                    final var counted = buckets(call);
                    if (!(counted instanceof Ok<Long, ErrorDetails>(var buckets))) {
                        return counted.cast();
                    }
                    Arrays.setAll(out, i -> bucket(i, size, buckets));
                }
                default -> {
                    if (call.general()) {
                        return general(call);
                    }
                    if (call.aggregate() == null) {
                        throw new IllegalArgumentException("window function " + call.function());
                    }
                    return aggregated(call);
                }
            }
            return Result.ok(Arrays.asList(out));
        }

        /**
         * An aggregate {@code call}'s value for each row, through the accumulators GROUP BY uses: over the whole
         * partition one value; over a running frame an accumulator fed row by row, and for RANGE a peer group at a
         * time, so peers share a value. Its held values are charged to a budget of the partition.
         */
        private Result<List<Object>, ErrorDetails> aggregated(final Call call) {
            final var options = plan.options();
            final var budget = new Accumulator.Budget(options.rows(), options.spills() ? options.partition()
                    : Long.MAX_VALUE);
            final var evaluated = arguments(call);
            if (!(evaluated instanceof Ok<List<Column>, ErrorDetails>(var columns))) {
                return evaluated.cast();
            }
            final var out = new ArrayList<Object>(size);
            final var accumulator = Accumulator.of(call.aggregate(), budget);
            if (call.whole()) {
                feed(accumulator, columns, 0, size);
                final var result = result(accumulator, budget);
                if (!(result instanceof Ok<Object, ErrorDetails>(var value))) {
                    return result.cast();
                }
                for (var i = 0; i < size; i++) {
                    out.add(value);
                }
                return Result.ok(out);
            }
            for (var i = 0; i < size; ) {
                // A ROWS running frame ends at the row, a RANGE one at its last peer.
                final var end = call.frame().rows() ? i + 1 : last[i] + 1;
                feed(accumulator, columns, i, end);
                final var result = result(accumulator, budget);
                if (!(result instanceof Ok<Object, ErrorDetails>(var value))) {
                    return result.cast();
                }
                for (var j = i; j < end; j++) {
                    out.add(value);
                }
                i = end;
            }
            return Result.ok(out);
        }

        /**
         * {@code call}'s arguments over the partition.
         */
        private Result<List<Column>, ErrorDetails> arguments(final Call call) {
            final var columns = new ArrayList<Column>(call.arguments().size());
            for (final var argument : call.arguments()) {
                final var column = argument.column(all);
                if (!(column instanceof Ok<Column, ErrorDetails>(var value))) {
                    return column.cast();
                }
                columns.add(value);
            }
            return Result.ok(columns);
        }

        /**
         * {@code call}'s value for each row of the partition in hand: by its offset for LAG and LEAD, else over its
         * frame.
         */
        private Result<List<Object>, ErrorDetails> general(final Call call) {
            final var evaluated = arguments(call);
            if (!(evaluated instanceof Ok<List<Column>, ErrorDetails>(var columns))) {
                return evaluated.cast();
            }
            final var value = columns.isEmpty() ? null : columns.getFirst();
            final var out = new Object[size];
            final var function = call.function();
            if (function.equals("LAG") || function.equals("LEAD")) {
                final var before = function.equals("LAG");
                final var scale = scale(call.arguments().getFirst());
                final var fallback = call.arguments().size() > 2 ? scale(call.arguments().get(2)) : 0;
                final var type = call.signature().type();
                final var target = call.signature().scale() == null ? 0 : call.signature().scale();
                for (var i = 0; i < size; i++) {
                    final var step = columns.size() > 1 ? columns.get(1).value(i) : (Object) 1L;
                    if (step == null) {
                        continue;
                    }
                    if (!(step instanceof Long offset) || offset < 0) {
                        return Result.fail(Kind.INVALID, function + " takes an offset of 0 or more, not " + step);
                    }
                    final var reach = Math.min(offset, size);
                    final var j = before ? i - reach : i + reach;
                    final var inside = j >= 0 && j < size;
                    final var picked = inside ? value.value((int) j) : columns.size() > 2 ? columns.get(2).value(i)
                            : null;
                    final var coerced = Kernels.coerce(picked, inside ? scale : fallback, type, target);
                    if (!(coerced instanceof Ok<Object, ErrorDetails>(var result))) {
                        return coerced.cast();
                    }
                    out[i] = result;
                }
                return Result.ok(Arrays.asList(out));
            }
            final var starts = new int[size];
            final var ends = new int[size];
            final var low = range(call.low());
            if (!(low instanceof Ok<List<Column>, ErrorDetails>(var lower))) {
                return low.cast();
            }
            final var high = range(call.high());
            if (!(high instanceof Ok<List<Column>, ErrorDetails>(var upper))) {
                return high.cast();
            }
            bounds(call.frame(), lower, upper, starts, ends);
            switch (function) {
                case "FIRST_VALUE" -> {
                    for (var i = 0; i < size; i++) {
                        out[i] = starts[i] <= ends[i] ? value.value(starts[i]) : null;
                    }
                    return Result.ok(Arrays.asList(out));
                }
                case "LAST_VALUE" -> {
                    for (var i = 0; i < size; i++) {
                        out[i] = starts[i] <= ends[i] ? value.value(ends[i]) : null;
                    }
                    return Result.ok(Arrays.asList(out));
                }
                case "NTH_VALUE" -> {
                    for (var i = 0; i < size; i++) {
                        final var position = columns.get(1).value(i);
                        if (position == null) {
                            continue;
                        }
                        if (!(position instanceof Long nth) || nth < 1) {
                            return Result.fail(Kind.INVALID, "NTH_VALUE takes a position of 1 or more, not "
                                    + position);
                        }
                        final var j = starts[i] + Math.min(nth, (long) size + 1) - 1;
                        out[i] = j <= ends[i] ? value.value((int) j) : null;
                    }
                    return Result.ok(Arrays.asList(out));
                }
                default -> {
                    return framed(call, columns, starts, ends);
                }
            }
        }

        /**
         * A RANGE bound's key and value columns over the partition; null for none.
         */
        private Result<List<Column>, ErrorDetails> range(final Range range) {
            if (range == null) {
                return Result.ok(null);
            }
            final var key = range.key().column(all);
            if (!(key instanceof Ok<Column, ErrorDetails>(var keys))) {
                return key.cast();
            }
            return range.value().column(all).map(values -> List.of(keys, values));
        }

        /**
         * Each row's frame under {@code frame}, as the first and last row of the partition in it (the first after the
         * last when it is empty). A RANGE offset finds its bound by a binary search of the
         * rows whose order key is not NULL, the keys and the bound of {@code low} and {@code high} compared in their
         * one type; a NULL key is a peer group of its own, which offsets reach only.
         */
        private void bounds(final Frame frame, final List<Column> low, final List<Column> high, final int[] starts,
                            final int[] ends) {
            // An offset past the partition reaches as far as one just past it.
            final var before = Math.min(frame.before() == null ? 0 : frame.before().longValue(), (long) size + 1);
            final var after = Math.min(frame.after() == null ? 0 : frame.after().longValue(), (long) size + 1);
            // The rows whose order key is not NULL, one run of the sorted rows.
            final var keys = low != null ? low.getFirst() : high != null ? high.getFirst() : null;
            var lowest = 0;
            var highest = size - 1;
            if (keys != null) {
                while (lowest < size && keys.isNull(lowest)) {
                    lowest++;
                }
                while (highest >= lowest && keys.isNull(highest)) {
                    highest--;
                }
            }
            final var ascending = plan.orders().isEmpty() || plan.orders().getFirst().ascending();
            final var run = new int[]{lowest, highest};
            for (var i = 0; i < size; i++) {
                if (keys != null && keys.isNull(i)) {
                    starts[i] = frame.start() == LogicalPlan.Window.Bound.UNBOUNDED_PRECEDING ? 0 : first[i];
                    ends[i] = frame.end() == LogicalPlan.Window.Bound.UNBOUNDED_FOLLOWING ? size - 1 : last[i];
                    continue;
                }
                // A RANGE bound on the far side of the current row (a TIME that wrapped past midnight) stops at it,
                // as in DuckDB.
                final long start = switch (frame.start()) {
                    case UNBOUNDED_PRECEDING -> 0;
                    case CURRENT -> frame.rows() ? i : first[i];
                    case PRECEDING -> frame.rows() ? i - before : Math.min(search(low, i, true, ascending, run), i);
                    case FOLLOWING -> frame.rows() ? i + before : search(low, i, true, ascending, run);
                    case UNBOUNDED_FOLLOWING -> size;
                };
                final long end = switch (frame.end()) {
                    case UNBOUNDED_FOLLOWING -> size - 1;
                    case CURRENT -> frame.rows() ? i : last[i];
                    case PRECEDING -> frame.rows() ? i - after : search(high, i, false, ascending, run) - 1;
                    case FOLLOWING -> frame.rows() ? i + after
                            : Math.max(search(high, i, false, ascending, run) - 1, i);
                    case UNBOUNDED_PRECEDING -> -1;
                };
                starts[i] = (int) Math.max(start, 0);
                ends[i] = (int) Math.min(end, size - 1);
            }
        }

        /**
         * An aggregate {@code call} over each row's frame: COUNT, SUM and AVG by prefix sums (a double part over a
         * frame that moves its start by a segment tree, so the frame's rows alone make its sum: a prefix difference
         * cancels, and keeps a NaN or an infinity long after it left the frame), MIN and MAX by a monotonic queue
         * (both frame ends only advance), any other recomputed over the frame within {@code maxJoinPairs} rows fed.
         */
        private Result<List<Object>, ErrorDetails> framed(final Call call, final List<Column> columns,
                                                          final int[] starts, final int[] ends) {
            final var out = new Object[size];
            final var value = columns.isEmpty() ? null : columns.getFirst();
            final var function = call.aggregate().function();
            switch (function) {
                case "COUNT", "SUM", "AVG" -> {
                    final var counts = new long[size + 1];
                    final var ints = new BigInteger[size + 1];
                    final var doubles = new double[size + 1];
                    // Each row's double, for the tree.
                    final var reals = new double[size];
                    ints[0] = BigInteger.ZERO;
                    var floats = false;
                    // COUNT counts values of any type; only SUM and AVG read them as numbers.
                    final var counting = function.equals("COUNT");
                    for (var j = 0; j < size; j++) {
                        final var v = value == null ? Boolean.TRUE : value.value(j);
                        counts[j + 1] = counts[j] + (v == null ? 0 : 1);
                        ints[j + 1] = ints[j];
                        doubles[j + 1] = doubles[j];
                        if (counting) {
                            continue;
                        }
                        switch (v) {
                            case null -> {
                            }
                            case BigInteger unscaled -> ints[j + 1] = ints[j + 1].add(unscaled);
                            case Double real -> {
                                floats = true;
                                doubles[j + 1] += real;
                                reals[j] = real;
                            }
                            case Float real -> {
                                floats = true;
                                doubles[j + 1] += real;
                                reals[j] = real;
                            }
                            case Number whole -> ints[j + 1] = ints[j + 1].add(BigInteger.valueOf(whole.longValue()));
                            case Boolean truth -> ints[j + 1] = truth ? ints[j + 1].add(BigInteger.ONE) : ints[j + 1];
                            default -> throw new IllegalArgumentException("Not a number: " + v);
                        }
                    }
                    var moving = false;
                    for (final var start : starts) {
                        moving |= start > 0;
                    }
                    final var tree = floats && moving ? new Tree(reals) : null;
                    final var scale = call.arguments().isEmpty() ? 0 : scale(call.arguments().getFirst());
                    for (var i = 0; i < size; i++) {
                        final var a = starts[i];
                        final var b = ends[i];
                        final var count = a <= b ? counts[b + 1] - counts[a] : 0;
                        if (function.equals("COUNT")) {
                            out[i] = count;
                            continue;
                        }
                        if (count == 0) {
                            continue;
                        }
                        final var sum = ints[b + 1].subtract(ints[a]);
                        final var real = a == 0 || tree == null ? doubles[b + 1] - doubles[a] : tree.sum(a, b);
                        if (function.equals("AVG")) {
                            out[i] = (sum.doubleValue() / Math.pow(10.0, scale) + real) / count;
                        } else if (floats) {
                            out[i] = sum.doubleValue() + real;
                        } else {
                            final var exact = Accumulator.Sum.exact(sum);
                            if (!(exact instanceof Ok<Object, ErrorDetails>(var total))) {
                                return exact.cast();
                            }
                            out[i] = total;
                        }
                    }
                    return Result.ok(Arrays.asList(out));
                }
                case "MIN", "MAX" -> {
                    final var greatest = function.equals("MAX");
                    final var queue = new ArrayDeque<Integer>();
                    var next = 0;
                    for (var i = 0; i < size; i++) {
                        final var a = starts[i];
                        final var b = ends[i];
                        while (next <= b) {
                            final var v = value.value(next);
                            if (v != null) {
                                while (!queue.isEmpty()) {
                                    final var c = Kernels.compare(value.value(queue.peekLast()), v);
                                    if (greatest ? c <= 0 : c >= 0) {
                                        queue.pollLast();
                                    } else {
                                        break;
                                    }
                                }
                                queue.addLast(next);
                            }
                            next++;
                        }
                        while (!queue.isEmpty() && queue.peekFirst() < a) {
                            queue.pollFirst();
                        }
                        out[i] = a <= b && !queue.isEmpty() ? value.value(queue.peekFirst()) : null;
                    }
                    return Result.ok(Arrays.asList(out));
                }
                default -> {
                    final var options = plan.options();
                    final var budget = new Accumulator.Budget(options.rows(), options.spills() ? options.partition()
                            : Long.MAX_VALUE);
                    final var cap = options.pairs();
                    var fed = 0L;
                    for (var i = 0; i < size; i++) {
                        final var accumulator = Accumulator.of(call.aggregate(), budget);
                        feed(accumulator, columns, starts[i], ends[i] + 1);
                        final var before = fed;
                        fed += Math.max(0, ends[i] - starts[i] + 1);
                        // The deadline, checked once every 65,536 rows fed: a frame is recomputed for each row.
                        if ((before >>> 16) != (fed >>> 16)) {
                            final var checked = Deadline.check();
                            if (!checked.ok()) {
                                return checked.cast();
                            }
                        }
                        if (cap != null && fed > cap) {
                            return Result.fail(Kind.LIMIT, function + " over its window frame read more than " + cap
                                    + " rows (maxJoinPairs)");
                        }
                        final var result = result(accumulator, budget);
                        if (!(result instanceof Ok<Object, ErrorDetails>(var computed))) {
                            return result.cast();
                        }
                        out[i] = computed;
                    }
                    return Result.ok(Arrays.asList(out));
                }
            }
        }

        /**
         * NTILE's bucket count, read from the partition's first row, a number above 0, read
         * for each call.
         */
        private Result<Long, ErrorDetails> buckets(final Call call) {
            final var column = call.arguments().getFirst().column(all.slice(0, 1));
            if (!(column instanceof Ok<Column, ErrorDetails>(var value))) {
                return column.cast();
            }
            final var count = value.value(0);
            if (!(count instanceof Long buckets) || buckets <= 0) {
                return Result.fail(Kind.INVALID, "NTILE takes a number of buckets above 0, not " + count);
            }
            return Result.ok(buckets);
        }
    }

    /**
     * A segment tree of a partition's doubles, the sum of any run of rows from their values.
     */
    private static final class Tree {

        private final int size;
        private final double[] nodes;

        Tree(final double[] values) {
            var width = 1;
            while (width < values.length) {
                width <<= 1;
            }
            size = width;
            nodes = new double[2 * width];
            System.arraycopy(values, 0, nodes, width, values.length);
            for (var j = width - 1; j > 0; j--) {
                nodes[j] = nodes[2 * j] + nodes[2 * j + 1];
            }
        }

        /**
         * The sum of rows {@code first} to {@code last}, both included.
         */
        double sum(final int first, final int last) {
            var left = 0.0;
            var right = 0.0;
            var a = first + size;
            var b = last + size + 1;
            while (a < b) {
                if ((a & 1) == 1) {
                    left += nodes[a++];
                }
                if ((b & 1) == 1) {
                    right = nodes[--b] + right;
                }
                a >>= 1;
                b >>= 1;
            }
            return left + right;
        }
    }
}
