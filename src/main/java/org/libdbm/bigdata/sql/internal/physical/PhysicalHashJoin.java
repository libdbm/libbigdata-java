package org.libdbm.bigdata.sql.internal.physical;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.core.internal.Columns;
import org.libdbm.bigdata.core.internal.Counters;
import org.libdbm.bigdata.core.internal.Key;
import org.libdbm.bigdata.core.internal.Profile;
import org.libdbm.bigdata.sql.EngineOptions;
import org.libdbm.bigdata.sql.internal.*;
import org.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import org.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import org.libdbm.bigdata.sql.internal.spill.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.function.Function;
import java.util.function.IntConsumer;
import java.util.function.Supplier;

/**
 * A join of two inputs: the one operator for every join type. With key equalities it hashes one side by key and probes
 * it with the other; with none and a residual it compares every pair (a nested loop, bounded by
 * {@link EngineOptions#pairs}); a cross join pairs every row with every row. A NULL key part never matches. The output
 * is each key that shares its name and qualifier on both sides (USING) once, merged (the left key for INNER and LEFT,
 * the right for RIGHT, the two coalesced for FULL) in the keys' common type, then the other left columns, then the
 * right ones without those keys, the null-padded side widened to nullable; with {@code own}, each side's own key column
 * follows, under the key's name and {@link #OWN}, so {@code t.id} reads t's own key.
 *
 * <p>With spilling on, a build side past the spill threshold, or one the memory manager denies, is partitioned with
 * the probe side by key hash to spill files in the directory of the session in force when the join was built (a
 * grace hash join), and the partitions are joined one pair at a time: a partition still too large is partitioned
 * again with a salted hash, and at the recursion cap joined by a block nested loop. The right side of a cross join or
 * nested loop spills to one run, read again for each left batch; one that fits stays reserved until the join is
 * closed. Every join type gives the rows it gives in memory. Within a batch a LEFT or FULL join emits its null-padded
 * left rows after the matched ones.
 *
 * @param left     the left (probe) input
 * @param right    the right (build) input
 * @param keys     the key equalities, one per ANDed {@code left = right}; empty for a cross join or a nested loop
 * @param type     how the inputs pair
 * @param residual the condition beyond the keys, over {@link #pairs} and boolean, that a pair must meet, or null
 * @param own      whether a SQL USING join: each merged key takes a qualifier of its own ({@link #merged}), and each side's
 *                 own key column follows the others ({@link #OWN})
 * @param options  the engine's settings: the spill threshold, and the output and pair caps
 * @param schema   the joined schema, computed once: a planner asks for it again and again, and computing it each time
 *                 would walk the whole chain of joins below each time
 */
public record PhysicalHashJoin(PhysicalPlan left, PhysicalPlan right, List<Equality> keys, LogicalPlan.Join.Type type,
                               PhysicalExpression residual, boolean own, EngineOptions options,
                               Schema schema) implements PhysicalPlan {

    /**
     * The suffix of a side's own USING key column: {@code t.id} over {@code t JOIN u USING (id)} reads t's own key,
     * NULL where t has no row, while the bare {@code id} reads the merged key (as in PostgreSQL and DuckDB). No
     * unquoted name holds it, and no bare name reaches it.
     */
    public static final String OWN = "\u0000own";

    /**
     * The start of a merged USING key's qualifier, which no table alias holds ({@link #merged}).
     */
    private static final String MERGED = "\u0000";

    /**
     * Checks the components and copies the keys.
     *
     * @param left     the left input
     * @param right    the right input
     * @param keys     the key equalities
     * @param type     the join type
     * @param residual the residual, or null
     * @param own      whether a SQL USING join keeps each side's own key
     * @param options  the engine's settings
     * @param schema   the joined schema, {@link #fields} of the inputs
     */
    public PhysicalHashJoin {
        Objects.requireNonNull(left, "left");
        Objects.requireNonNull(right, "right");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(schema, "schema");
        keys = List.copyOf(keys);
    }

    /**
     * The join of {@code left} and {@code right}, its schema computed from theirs; throws
     * {@link IllegalArgumentException} for a repeated qualifier and name.
     *
     * @param left     the left input
     * @param right    the right input
     * @param keys     the key equalities
     * @param type     the join type
     * @param residual the residual, or null
     * @param own      whether a SQL USING join keeps each side's own key
     * @param options  the engine's settings
     */
    public PhysicalHashJoin(final PhysicalPlan left, final PhysicalPlan right, final List<Equality> keys,
                            final LogicalPlan.Join.Type type, final PhysicalExpression residual, final boolean own,
                            final EngineOptions options) {
        this(left, right, keys, type, residual, own, options, new Schema(fields(left.schema(), right.schema(), keys,
                type, own)));
    }

    /**
     * The fields a residual is evaluated against: every left field, then every right field, none dropped.
     *
     * @param left  the left input's schema
     * @param right the right input's schema
     * @return the fields, which may repeat a qualifier and name
     */
    public static List<Field> pairs(final Schema left, final Schema right) {
        final var fields = new ArrayList<>(left.fields());
        fields.addAll(right.fields());
        return fields;
    }

    /**
     * The fields of {@code pairs} that {@code expressions} read, by index: all of them for an expression that cannot
     * say. Each reference resolves as a batch read does.
     *
     * @param pairs       the pair fields ({@link #pairs})
     * @param expressions the expressions over them
     * @return the indices in order, or the Err of a schema or reference that does not resolve
     */
    static Result<List<Integer>, ErrorDetails> reads(final List<Field> pairs,
                                                     final List<PhysicalExpression> expressions) {
        final var all = Schema.of(pairs);
        if (!(all instanceof Ok<Schema, ErrorDetails>(var schema))) {
            return all.cast();
        }
        final var indices = new TreeSet<Integer>();
        for (final var expression : expressions) {
            final var references = expression.references();
            if (references.isEmpty()) {
                for (var i = 0; i < pairs.size(); i++) {
                    indices.add(i);
                }
                continue;
            }
            for (final var reference : references.get()) {
                final var resolved = schema.resolve(reference.name(), reference.qualifier(), false);
                if (!(resolved instanceof Ok<Integer, ErrorDetails>(var index))) {
                    return resolved.cast();
                }
                if (index >= 0) {
                    indices.add(index);
                }
            }
        }
        return Result.ok(List.copyOf(indices));
    }

    /**
     * The right fields kept once from the left: each key column of the same name and qualifier on both sides
     * (USING). A qualified {@code a.id = b.id} keeps both, so a later join can read either.
     *
     * @param right the right input's schema
     * @param keys  the key equalities
     * @return the indices of the right fields to drop
     */
    public static Set<Integer> drop(final Schema right, final List<Equality> keys) {
        final var drop = new HashSet<Integer>();
        for (final var key : keys) {
            if (key.shared()) {
                final var index = index(right, key.right());
                if (index >= 0) {
                    drop.add(index);
                }
            }
        }
        return drop;
    }

    /**
     * The order of the left columns in the output: each key kept once (USING, NATURAL) first, in key order, then the
     * other left columns, as standard SQL puts the join columns first.
     *
     * @param left  the left input's schema
     * @param right the right input's schema
     * @param keys  the key equalities
     * @return the left column indices, each once
     */
    public static List<Integer> order(final Schema left, final Schema right, final List<Equality> keys) {
        final var order = new ArrayList<Integer>(left.size());
        for (final var key : keys) {
            final var index = index(left, key.left());
            if (key.shared() && index >= 0 && index(right, key.right()) >= 0 && !order.contains(index)) {
                order.add(index);
            }
        }
        for (var i = 0; i < left.size(); i++) {
            if (!order.contains(i)) {
                order.add(i);
            }
        }
        return order;
    }

    /**
     * The joined fields, the null-producing side widened to nullable: an outer join pads its unmatched rows with
     * nulls, so a field its source declared non-nullable no longer is. The keys kept once come first ({@link
     * #order}), each merged in the two keys' common type ({@link #unify}); with {@code own} each takes the qualifier
     * {@link #merged} gives it, and each side's own key column follows the right fields ({@link #owned}). A semi or
     * anti join emits the left fields as they are.
     *
     * @param left  the left input's schema
     * @param right the right input's schema
     * @param keys  the key equalities
     * @param type  the join type
     * @param own   whether a SQL USING join keeps each side's own key
     * @return the fields, which may repeat a qualifier and name (the caller checks)
     */
    public static List<Field> fields(final Schema left, final Schema right, final List<Equality> keys,
                                     final LogicalPlan.Join.Type type, final boolean own) {
        if (type.semi()) {
            return left.fields();
        }
        final var drop = drop(right, keys);
        final var twins = twins(left, right, keys);
        final var padLeft = type == LogicalPlan.Join.Type.RIGHT || type == LogicalPlan.Join.Type.FULL;
        final var padRight = type == LogicalPlan.Join.Type.LEFT || type == LogicalPlan.Join.Type.FULL;
        final var fields = new ArrayList<Field>(left.size() + right.size());
        for (final int i : order(left, right, keys)) {
            final var field = left.get(i);
            final var twin = twins.get(i);
            if (twin == null) {
                fields.add(padLeft ? field.withNullable(true) : field);
                continue;
            }
            final var other = right.get(twin);
            final var nullable = switch (type) {
                case RIGHT -> other.nullable();
                case FULL -> field.nullable() && other.nullable();
                default -> field.nullable();
            };
            final var merged = unify(field, other).withNullable(nullable);
            fields.add(own ? merged.withQualifier(merged(field.qualifier())) : merged);
        }
        for (var j = 0; j < right.size(); j++) {
            if (!drop.contains(j)) {
                fields.add(padRight ? right.get(j).withNullable(true) : right.get(j));
            }
        }
        if (own) {
            for (final var source : owned(left, right, keys)) {
                final var field = (source.left() ? left : right).get(source.index());
                fields.add(field.withName(field.name() + OWN)
                        .withNullable(field.nullable() || (source.left() ? padLeft : padRight)));
            }
        }
        return fields;
    }

    /**
     * The qualifier of a merged USING key whose left key carries {@code qualifier}: one no table alias holds, so
     * {@code t.id} reaches t's own key and a further USING join on the key keeps this one.
     *
     * @param qualifier the left key's qualifier, or null
     * @return the merged key's qualifier
     */
    public static String merged(final String qualifier) {
        if (qualifier != null && qualifier.startsWith(MERGED)) {
            return qualifier;
        }
        return MERGED + (qualifier == null ? "" : qualifier);
    }

    /**
     * The own key columns a SQL USING join keeps after its other columns, in key order, left before right: each
     * side's key that a qualifier names, unless it is itself an earlier join's merged key.
     *
     * @param left  the left input's schema
     * @param right the right input's schema
     * @param keys  the key equalities
     * @return the columns, by side and index
     */
    public static List<Source> owned(final Schema left, final Schema right, final List<Equality> keys) {
        final var out = new ArrayList<Source>();
        final var twins = twins(left, right, keys);
        for (final var key : keys) {
            final var l = index(left, key.left());
            if (!key.shared() || !twins.containsKey(l)) {
                continue;
            }
            final var qualifier = left.get(l).qualifier();
            if (qualifier != null && !qualifier.startsWith(MERGED)) {
                out.add(new Source(true, l));
            }
            final var r = twins.get(l);
            final var other = right.get(r).qualifier();
            if (other != null && !other.startsWith(MERGED)) {
                out.add(new Source(false, r));
            }
        }
        return out;
    }

    /**
     * The field a USING key merges {@code left} and {@code right} into: their common type, a decimal at the wider
     * scale and integer part (as a set operation reconciles its branches), under the left key's name.
     *
     * @param left  the left key's field
     * @param right the right key's field
     * @return the merged field
     */
    static Field unify(final Field left, final Field right) {
        if (left.type() == right.type() && Objects.equals(left.scale(), right.scale())
                && Objects.equals(left.precision(), right.precision())) {
            return left;
        }
        final var type = DataType.common(left.type(), right.type()).orElse(left.type());
        if (type != DataType.DECIMAL) {
            return left.withType(type).withDecimal(null, null);
        }
        final var a = digits(left);
        final var b = digits(right);
        final var scale = Math.max(scale(left), scale(right));
        return left.withType(type).withDecimal(a == null || b == null ? null
                : Math.min(38, Math.max(a, b) + scale), scale);
    }

    // A key's decimal scale: its own, or 0 for an integer.
    private static int scale(final Field field) {
        return field.type() == DataType.DECIMAL && field.scale() != null ? field.scale() : 0;
    }

    // A key's integer digits: a decimal's precision less its scale, or an integer type's widest.
    private static Integer digits(final Field field) {
        return switch (field.type()) {
            case DECIMAL -> field.precision() == null ? null : field.precision() - scale(field);
            case INT8 -> 3;
            case INT16 -> 5;
            case INT32 -> 10;
            case INT64 -> 19;
            default -> null;
        };
    }

    /**
     * Left key index to right key index for each shared key both sides hold.
     */
    private static Map<Integer, Integer> twins(final Schema left, final Schema right, final List<Equality> keys) {
        final var twins = new HashMap<Integer, Integer>();
        for (final var key : keys) {
            if (!key.shared()) {
                continue;
            }
            final var l = index(left, key.left());
            final var r = index(right, key.right());
            if (l >= 0 && r >= 0) {
                twins.put(l, r);
            }
        }
        return twins;
    }

    // The index of reference in schema, falling back to a bare match for an unknown qualifier as a batch read does;
    // -1 when absent or ambiguous (the builder reports both before a join is made).
    private static int index(final Schema schema, final Reference reference) {
        final var resolved = schema.resolve(reference.name(), reference.qualifier(), false);
        return resolved instanceof Ok<Integer, ErrorDetails>(var value) ? value : -1;
    }

    /**
     * {@code a} times {@code b}, held at most 2^53 so an estimate never wraps.
     */
    private static long product(final long a, final long b) {
        final var most = 1L << 53;
        return a == 0 || b <= most / a ? a * b : most;
    }

    /**
     * The estimates: an inner join with keys about its larger input, as a key mostly leads to one row; without
     * keys, and for a cross join, every pair ({@link #product}); a 10% match rate for a semi join and its complement
     * for an anti join.
     */
    @Override
    public OptionalLong estimate() {
        final var lefts = left.estimate();
        final var rights = right.estimate();
        if (lefts.isEmpty() || rights.isEmpty()) {
            return OptionalLong.empty();
        }
        final var l = lefts.getAsLong();
        final var r = rights.getAsLong();
        return OptionalLong.of(switch (type) {
            case INNER -> keys.isEmpty() ? product(l, r) : Math.max(l, r);
            case LEFT -> l;
            case RIGHT -> r;
            case FULL -> l + r;
            case CROSS -> product(l, r);
            case SEMI -> Math.round(l * 0.1);
            case ANTI, ANTI_NULL_AWARE -> Math.round(l * 0.9);
        });
    }

    /**
     * Whether the hash table is built on the left input and the right streamed through it: an inner join with no
     * residual whose left side is estimated smaller than its right. Outer, semi and anti joins build on the right,
     * where their unmatched-row handling lives.
     *
     * @return true to build on the left
     */
    public boolean swapped() {
        if (type != LogicalPlan.Join.Type.INNER || residual != null) {
            return false;
        }
        final var lefts = left.estimate();
        final var rights = right.estimate();
        return lefts.isPresent() && rights.isPresent() && lefts.getAsLong() < rights.getAsLong();
    }

    @Override
    public Operator execute() {
        return execute(null);
    }

    /**
     * The profile of the input column output {@code column} comes from, at most the join's estimated rows: a semi or
     * anti join's left columns, else the left columns in output order then the right ones it keeps; nothing for an
     * own key column of a USING join.
     */
    @Override
    public Profile profile(final int column) {
        if (type.semi()) {
            return left.profile(column).within(estimate());
        }
        final var order = order(left.schema(), right.schema(), keys);
        if (column < order.size()) {
            return left.profile(order.get(column)).within(estimate());
        }
        final var drop = drop(right.schema(), keys);
        var at = column - order.size();
        for (var i = 0; i < right.schema().size(); i++) {
            if (!drop.contains(i) && at-- == 0) {
                return right.profile(i).within(estimate());
            }
        }
        return Profile.NONE;
    }

    /**
     * Runs the join, calling {@code hook} as a semi or anti partition over its key-set budget is about to be
     * partitioned again, with the number of keys its set still holds, for tests.
     *
     * @param hook the call at each such re-partition, or null for none
     * @return the operator that runs the join
     */
    public Operator execute(final IntConsumer hook) {
        return new Joiner(this, left.execute(), right.execute(), hook);
    }

    /**
     * How a probe reads its streamed side against the built one.
     */
    private enum Stage {
        /**
         * Probe the hash table with each left batch.
         */
        PROBE,
        /**
         * Probe with each left batch, keeping the candidate pairs the residual holds for.
         */
        RESIDUAL,
        /**
         * Test each left row's key against the build's key set (a semi or anti join with no residual).
         */
        MEMBERS,
        /**
         * Emit every left row ({@code x NOT IN (empty)}).
         */
        ALL,
        /**
         * Probe the table built on the left with each right batch.
         */
        SWAPPED
    }

    /**
     * One piece of the join's work, done a step at a time as pull steps: a build and probe, a partition, a block
     * nested loop or a nested loop.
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
     * A column a key reads on one side.
     *
     * @param name      the column's name
     * @param qualifier its table alias, or null for a bare name
     */
    public record Reference(String name, String qualifier) {

        /**
         * Checks the name.
         *
         * @param name      the column's name
         * @param qualifier the alias, or null
         */
        public Reference {
            Objects.requireNonNull(name, "name");
        }
    }

    /**
     * One key equality: its left and right keys, their qualifiers and whether it is null-safe.
     *
     * @param left  the left input's column
     * @param right the right input's column
     * @param safe  true when a NULL matches a NULL ({@code IS NOT DISTINCT FROM}), as a set operation compares rows
     */
    public record Equality(Reference left, Reference right, boolean safe) {

        /**
         * Checks the references.
         *
         * @param left  the left column
         * @param right the right column
         * @param safe  true when a NULL matches a NULL
         */
        public Equality {
            Objects.requireNonNull(left, "left");
            Objects.requireNonNull(right, "right");
        }

        /**
         * An equality under which a NULL matches nothing.
         *
         * @param left  the left column
         * @param right the right column
         */
        public Equality(final Reference left, final Reference right) {
            this(left, right, false);
        }

        /**
         * Whether the two columns share a name and qualifier (USING, or an unqualified in-memory join), so the right
         * one is kept once, from the left; two unqualified names differing only in case are shared too, a SQL USING
         * key whose right side keeps its stored name ({@code v.Id} for {@code USING (id)}).
         *
         * @return true when both references are equal, or unqualified and equal in any case
         */
        public boolean shared() {
            return left.equals(right) || left.qualifier() == null && right.qualifier() == null
                    && left.name().equalsIgnoreCase(right.name());
        }
    }

    /**
     * One side's own key column of a USING join: the column at {@code index} of the left side, or of the right.
     *
     * @param left  whether of the left side
     * @param index the column's index in that side's schema
     */
    public record Source(boolean left, int index) {
    }

    /**
     * A growing list of index pairs: a left row, a right row, either negative for a null-padded side.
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

        int size() {
            return size;
        }

        /**
         * Add the pairs of {@code probe}'s rows until there are {@code capacity} of them or the probe is done
         * ({@link ChainProbe#fill}). {@code swapped} says the probe's rows are the right ones (a build on the left).
         * Whether there are {@code capacity} pairs, which the caller takes before adding more.
         */
        boolean fill(final ChainProbe probe, final boolean swapped, final int capacity) {
            if (left.length != capacity) {
                left = Arrays.copyOf(left, capacity);
                right = Arrays.copyOf(right, capacity);
            }
            size = swapped ? probe.fill(right, left, size) : probe.fill(left, right, size);
            return size >= capacity;
        }

        /**
         * Mark each pair's left row in {@code lefts} and its right row in {@code rights}, either null for none.
         */
        void mark(final boolean[] lefts, final boolean[] rights) {
            for (var k = 0; k < size; k++) {
                if (lefts != null) {
                    lefts[left[k]] = true;
                }
                if (rights != null) {
                    rights[right[k]] = true;
                }
            }
        }

        int[] lefts() {
            return Arrays.copyOf(left, size);
        }

        int[] rights() {
            return Arrays.copyOf(right, size);
        }

        void clear() {
            size = 0;
        }
    }

    /**
     * The batches of a list, then those of an input, which it leaves open: the streamed side of a probe.
     */
    static final class Replay implements Codec.Reader {

        private final ArrayDeque<Batch> batches;
        private final Operator input;

        Replay(final List<Batch> batches, final Operator input) {
            this.batches = new ArrayDeque<>(batches);
            this.input = input;
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            if (!batches.isEmpty()) {
                return Result.ok(Optional.of(batches.poll()));
            }
            return input == null ? Result.ok(Optional.empty()) : input.next();
        }

        @Override
        public void close() {
            batches.clear();
        }
    }

    /**
     * The join's iterator. On the first pull it reads the build side and pushes the tasks that join; each
     * pull then steps the task on top of the stack until a batch is queued. A build side that passes the spill
     * threshold, or that the memory manager denies, is partitioned by key hash with the probe side to spill files in
     * the session's directory (a grace hash join), and the partitions are joined one pair at a time; a partition
     * still too large is partitioned again with a salted hash, and at the recursion cap joined by a block nested
     * loop. The right side of a cross join or nested loop spills to one run, read again for each left batch.
     */
    static final class Joiner implements Operator {

        private static final Logger LOGGER = LoggerFactory.getLogger(Joiner.class);

        private static final int SIZE = PhysicalTableScan.SIZE;
        // The partitions of a re-partition, how often a partition is partitioned again, and the size under which a
        // partition is always built in memory.
        private static final int FANOUT = 16;
        private static final int DEPTH = 6;
        private static final long FLOOR = 1 << 20;
        // What a null key routes by: every null key of both sides to one partition.
        private static final Key NULL = new Key(List.of());

        private final PhysicalHashJoin plan;
        private final Operator left;
        private final Operator right;
        private final LogicalPlan.Join.Type type;
        private final Schema schema;
        private final Set<Integer> drop;
        // The left columns in output order: the keys kept once first.
        private final List<Integer> order;
        // Each kept left key column whose right twin was dropped: the one output column merges the two (the right
        // key for a RIGHT join, the two coalesced for FULL) in their common type, as USING requires.
        private final Map<Integer, Integer> merged;
        // The own key columns a SQL USING join keeps after the others.
        private final List<Source> owned;
        private final List<Reference> leftKeys;
        private final List<Reference> rightKeys;
        // The key columns' decimal scales, from the plan's schemas, null where a key is not a decimal; an integer or
        // float key against a decimal one takes scale 0, so both key as decimals.
        private final Integer[] lefts;
        // Whether each key part matches NULL with NULL, and each part whose NULL gives a row no match.
        private final boolean[] safe;
        private final boolean[] skips;
        private final Integer[] rights;
        // Why the keys are never chained (a decimal key, an integer against a float), or null when they may be.
        private final String boxed;
        // Real-typed empty columns of each side, for the null-padded side of an unmatched row.
        private final List<Column> leftEmpty;
        private final List<Column> rightEmpty;
        private final Long cap;
        private final ArrayDeque<Batch> queue = new ArrayDeque<>();
        // The work left, the next on top.
        private final ArrayDeque<Task> tasks = new ArrayDeque<>();
        // The build side's share of the engine's memory budget, held until close.
        private final MemoryManager.Reservation reservation = MemoryManager.reservation();
        // A partition's distinct-key set's share, held while the partition is probed.
        private final MemoryManager.Reservation keys = MemoryManager.reservation();
        // Called with the key set's size as a semi or anti partition is partitioned again, or null.
        private final IntConsumer hook;
        // The spills being written and the runs not yet deleted, in the spill session in force when the join was
        // built, as a stream reads its batches outside it: close removes them, so a join that fails, times out or is
        // closed part way leaves no spill file.
        private final Spills spills = new Spills(Session.current().orElse(null), "A join");
        // The spill threshold, or none with spilling off.
        private final long limit;
        private List<Field> pairs;
        private List<Integer> reads;
        private boolean started;
        private boolean done;
        private long emitted;
        private long compared;

        Joiner(final PhysicalHashJoin plan, final Operator left, final Operator right, final IntConsumer hook) {
            this.plan = plan;
            this.hook = hook;
            this.left = left;
            this.right = right;
            this.type = plan.type();
            this.limit = plan.options().spills() ? plan.options().threshold() : Long.MAX_VALUE;
            this.drop = drop(right.schema(), plan.keys());
            this.schema = new Schema(fields(left.schema(), right.schema(), plan.keys(), type, plan.own()));
            this.order = order(left.schema(), right.schema(), plan.keys());
            this.merged = type.semi() ? Map.of() : twins(left.schema(), right.schema(), plan.keys());
            this.owned = plan.own() && !type.semi() ? owned(left.schema(), right.schema(), plan.keys()) : List.of();
            this.leftKeys = plan.keys().stream().map(Equality::left).toList();
            this.rightKeys = plan.keys().stream().map(Equality::right).toList();
            final var count = plan.keys().size();
            this.lefts = new Integer[count];
            this.safe = new boolean[count];
            this.skips = new boolean[count];
            this.rights = new Integer[count];
            for (var j = 0; j < count; j++) {
                final var key = plan.keys().get(j);
                safe[j] = key.safe();
                skips[j] = !key.safe();
                lefts[j] = scale(left.schema(), key.left());
                rights[j] = scale(right.schema(), key.right());
                // A decimal key against an integer or float one: the number keys as a decimal of scale 0, since a raw
                // long never equals a Decimal.
                if (lefts[j] != null && rights[j] == null && number(right.schema(), key.right())) {
                    rights[j] = 0;
                } else if (rights[j] != null && lefts[j] == null && number(left.schema(), key.left())) {
                    lefts[j] = 0;
                }
            }
            this.boxed = boxed(left.schema(), right.schema());
            this.leftEmpty = Columns.empty(left.schema());
            this.rightEmpty = Columns.empty(right.schema());
            this.cap = plan.options().rows();
        }

        /**
         * The decimal scale of the key column {@code reference} names in {@code schema}.
         *
         * @param schema    a side's schema
         * @param reference the key column
         * @return its scale, or null when it is no decimal or not found
         */
        static Integer scale(final Schema schema, final Reference reference) {
            final var index = index(schema, reference);
            if (index < 0) {
                return null;
            }
            final var field = schema.get(index);
            return field.type() == DataType.DECIMAL ? field.scale() : null;
        }

        /**
         * Whether the key column {@code reference} names in {@code schema} is an integer or a float.
         *
         * @param schema    a side's schema
         * @param reference the key column
         * @return whether it is a number other than a decimal
         */
        static boolean number(final Schema schema, final Reference reference) {
            final var index = index(schema, reference);
            if (index < 0) {
                return false;
            }
            final var type = schema.get(index).type();
            return type.integer() || type == DataType.FLOAT32 || type == DataType.FLOAT64;
        }

        /**
         * Each key's narrowing of what {@code gathers} gathered, null where none; null for no gathers.
         */
        private static Narrowing[] narrowings(final Narrowing.Gather[] gathers) {
            if (gathers == null) {
                return null;
            }
            final var out = new Narrowing[gathers.length];
            for (var j = 0; j < out.length; j++) {
                out[j] = gathers[j] == null ? null : gathers[j].narrowing();
            }
            return out;
        }

        /**
         * Adds {@code batch}'s values of each key {@code gathers} gathers, read by {@code keys}.
         */
        private static Result<Void, ErrorDetails> gather(final Narrowing.Gather[] gathers, final Batch batch,
                                                         final List<Reference> keys) {
            if (gathers == null) {
                return Result.ok(null);
            }
            return columns(batch, keys).map(columns -> {
                for (var j = 0; j < gathers.length; j++) {
                    if (gathers[j] != null) {
                        gathers[j].add(columns.get(j));
                    }
                }
                return null;
            });
        }

        /**
         * Hands each key's narrowing to {@code probing}, its column read by {@code keys}: an empty build hands none,
         * as it leaves nothing to keep.
         */
        private static void hand(final Narrowing.Gather[] gathers, final Operator probing,
                                 final List<Reference> keys) {
            if (gathers == null) {
                return;
            }
            for (var j = 0; j < gathers.length; j++) {
                final var narrowing = gathers[j] == null ? null : gathers[j].narrowing();
                if (narrowing != null) {
                    probing.narrow(index(probing.schema(), keys.get(j)), narrowing);
                }
            }
        }

        /**
         * {@code batches} as one batch, with real empty columns when there are none.
         *
         * @param batches the batches
         * @param schema  their schema
         * @return the batch, or an Err as concatenation gives
         */
        static Result<Batch, ErrorDetails> whole(final List<Batch> batches, final Schema schema) {
            if (batches.isEmpty()) {
                return Result.ok(new Batch(Columns.empty(schema), schema, 0));
            }
            return Batch.concat(batches, schema);
        }

        /**
         * Read {@code run}, giving each batch to {@code each} until it answers false; the reader is closed either
         * way.
         *
         * @param run  the run
         * @param each the reader of each batch, false to stop
         * @return true when the run was read to its end, false when {@code each} stopped it, or the first Err
         */
        static Result<Boolean, ErrorDetails> scan(final Run run,
                                                  final Function<Batch, Result<Boolean, ErrorDetails>> each) {
            final var opened = run.read();
            if (!(opened instanceof Ok<Codec.Reader, ErrorDetails>(var reader))) {
                return opened.cast();
            }
            try {
                while (true) {
                    final var pulled = reader.next();
                    if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                        return pulled.cast();
                    }
                    if (next.isEmpty()) {
                        return Result.ok(true);
                    }
                    final var kept = each.apply(next.get());
                    if (!(kept instanceof Ok<Boolean, ErrorDetails>(var going))) {
                        return kept;
                    }
                    if (!going) {
                        return Result.ok(false);
                    }
                }
            } finally {
                reader.close();
            }
        }

        /**
         * The key columns {@code references} name in {@code batch}, in key order.
         *
         * @param batch      the rows
         * @param references the key columns
         * @return the columns, or INVALID for one not found
         */
        static Result<List<Column>, ErrorDetails> columns(final Batch batch,
                                                          final List<Reference> references) {
            final var out = new ArrayList<Column>(references.size());
            for (final var reference : references) {
                final var found = batch.column(reference.name(), reference.qualifier());
                if (!(found instanceof Ok<Optional<Column>, ErrorDetails>(var column))) {
                    return found.cast();
                }
                if (column.isEmpty()) {
                    return Result.fail(Kind.INVALID, "Field not found: " + reference.name());
                }
                out.add(column.get());
            }
            return Result.ok(out);
        }

        /**
         * The join key of {@code row} over {@code columns}, each part at its scale in {@code scales}, a NULL part
         * {@code safe} says matches NULL a part of the key: {@link #key(List, Integer[], int)} for a join of its own.
         *
         * @param columns the key columns
         * @param scales  each key column's decimal scale, or null
         * @param safe    whether each key part matches NULL with NULL
         * @param row     the row
         * @return the key, or null when it never matches
         */
        static Object key(final List<Column> columns, final Integer[] scales, final boolean[] safe, final int row) {
            if (columns.size() == 1) {
                final var value = columns.getFirst().value(row);
                if (value == null) {
                    return safe[0] ? new Key(Collections.singletonList(null)) : null;
                }
                return Key.canonical(value, scales[0]);
            }
            final var parts = new ArrayList<Object>(columns.size());
            for (var j = 0; j < columns.size(); j++) {
                final var value = columns.get(j).value(row);
                if (value == null && !safe[j]) {
                    return null;
                }
                parts.add(value == null ? null : Key.canonical(value, scales[j]));
            }
            return new Key(parts);
        }

        /**
         * Why the keys of this join over {@code a} and {@code b} are never chained, or null when they may be: any
         * decimal key, or one reconciled with a decimal, as each keys as a {@code Decimal}, and an integer against a
         * float, which must never be read as one lane ({@link Columns#of} would, so the join refuses it here).
         */
        private String boxed(final Schema a, final Schema b) {
            for (var j = 0; j < lefts.length; j++) {
                if (lefts[j] != null || rights[j] != null) {
                    return "a decimal key";
                }
            }
            for (final var key : plan.keys()) {
                final var x = index(a, key.left());
                final var y = index(b, key.right());
                if (x >= 0 && y >= 0) {
                    final var one = a.get(x).type();
                    final var other = b.get(y).type();
                    if (one.integer() && other.floating() || one.floating() && other.integer()) {
                        return "an integer against a float";
                    }
                }
            }
            return null;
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

        /**
         * End the join with {@code failure}: nothing more is read or queued.
         */
        private Result<Optional<Batch>, ErrorDetails> failed(final Result<Void, ErrorDetails> failure) {
            done = true;
            queue.clear();
            return failure.cast();
        }

        /**
         * Read the build side and push the tasks that join.
         */
        private Result<Void, ErrorDetails> start() {
            if (plan.residual() != null) {
                final var read = reads();
                if (!read.ok()) {
                    return read;
                }
            }
            final var loop = plan.keys().isEmpty() && plan.residual() != null;
            if (loop || type == LogicalPlan.Join.Type.CROSS) {
                return Side.of(right, spills, reservation, limit).map(side -> {
                    tasks.push(new Cross(side, loop));
                    return null;
                });
            }
            final var replay = new ArrayList<Batch>();
            if (plan.swapped()) {
                final var drained = fill(replay);
                if (!(drained instanceof Ok<Boolean, ErrorDetails>(var fits))) {
                    return drained.cast();
                }
                if (fits) {
                    // Built on the left: its keys narrow the right side, not yet read.
                    final var gathers = gathers(true, true);
                    for (final var batch : replay) {
                        final var gathered = gather(gathers, batch, leftKeys);
                        if (!gathered.ok()) {
                            return gathered;
                        }
                    }
                    hand(gathers, right, rightKeys);
                    return whole(replay, left.schema()).map(build -> {
                        tasks.push(new Probe(Stage.SWAPPED, build, null, new Replay(List.of(), right), false, null,
                                null));
                        return null;
                    });
                }
            }
            return grace(new Replay(replay, left));
        }

        /**
         * A gatherer of the build's values for each key that can narrow the probe side, or
         * null when none can: only for a join that keeps no probe row without a match (INNER, SEMI, or the left side
         * of a RIGHT join; a swapped build is INNER), and for a key that is not NULL-safe, of kinds
         * {@link Narrowing#kind} allows on both sides (decimals of one scale), whose probe column can still reach a
         * file scan not yet opened.
         *
         * @param swapped whether the build is the left side and the right probes
         * @param scan    whether only a key whose probe column reaches a file scan gathers (else a spilled join's own
         *                filter)
         */
        private Narrowing.Gather[] gathers(final boolean swapped, final boolean scan) {
            if (!swapped && type != LogicalPlan.Join.Type.INNER && type != LogicalPlan.Join.Type.SEMI
                    && type != LogicalPlan.Join.Type.RIGHT) {
                return null;
            }
            final var probing = swapped ? right : left;
            final var built = swapped ? left.schema() : right.schema();
            final var keys = plan.keys();
            final var out = new Narrowing.Gather[keys.size()];
            var any = false;
            for (var j = 0; j < keys.size(); j++) {
                final var probe = index(probing.schema(), swapped ? keys.get(j).right() : keys.get(j).left());
                final var build = index(built, swapped ? keys.get(j).left() : keys.get(j).right());
                // A decimal key only against a decimal of its scale: an integer or float one keys as a decimal.
                if (safe[j] || probe < 0 || build < 0 || !Objects.equals(lefts[j], rights[j])) {
                    continue;
                }
                final var a = probing.schema().get(probe).type();
                final var b = built.get(build).type();
                if (Narrowing.kind(a, b) && (!scan || probing.narrows(probe))) {
                    out[j] = new Narrowing.Gather(rights[j]);
                    any = true;
                }
            }
            return any ? out : null;
        }

        /**
         * The gathers a spilling build adds to {@code held}, the gathers of the keys a scan takes: one for each key
         * whose build values can filter the probe rows written, where {@code held} has none; null elsewhere, and null
         * for none.
         */
        private Narrowing.Gather[] added(final Narrowing.Gather[] held) {
            final var all = gathers(false, false);
            if (all == null) {
                return null;
            }
            var any = false;
            for (var j = 0; j < all.length; j++) {
                if (held != null && held[j] != null) {
                    all[j] = null;
                }
                any |= all[j] != null;
            }
            return any ? all : null;
        }

        /**
         * The rows of the probe {@code batch} whose every key {@code narrowings} holds, those it drops counted: a
         * row outside one has no match.
         */
        private Result<Batch, ErrorDetails> keep(final Batch batch, final Narrowing[] narrowings) {
            if (narrowings == null) {
                return Result.ok(batch);
            }
            return columns(batch, leftKeys).map(columns -> {
                boolean[] mask = null;
                for (var j = 0; j < narrowings.length; j++) {
                    if (narrowings[j] == null) {
                        continue;
                    }
                    final var holds = narrowings[j].holds(columns.get(j));
                    if (mask == null) {
                        mask = holds;
                    } else {
                        for (var i = 0; i < mask.length; i++) {
                            mask[i] &= holds[i];
                        }
                    }
                }
                if (mask == null) {
                    return batch;
                }
                final var out = batch.filter(mask);
                Counters.drop(batch.rows() - out.rows());
                return out;
            });
        }

        @Override
        public boolean narrows(final int column) {
            final var source = source(column);
            return source != null && (source.left() ? left : right).narrows(source.index());
        }

        @Override
        public boolean narrow(final int column, final Narrowing narrowing) {
            final var source = source(column);
            return source != null && (source.left() ? left : right).narrow(source.index(), narrowing);
        }

        /**
         * The input column output {@code column} copies as it is, or null: a merged USING key, an own key column, a
         * null-padded side's column, or any once the join has started reading.
         */
        private Source source(final int column) {
            if (started) {
                return null;
            }
            if (type.semi()) {
                return new Source(true, column);
            }
            final var padLeft = type == LogicalPlan.Join.Type.RIGHT || type == LogicalPlan.Join.Type.FULL;
            final var padRight = type == LogicalPlan.Join.Type.LEFT || type == LogicalPlan.Join.Type.FULL;
            if (column < order.size()) {
                final var index = order.get(column);
                return padLeft || merged.containsKey(index) ? null : new Source(true, index);
            }
            var at = column - order.size();
            for (var i = 0; i < right.schema().size(); i++) {
                if (drop.contains(i)) {
                    continue;
                }
                if (at-- == 0) {
                    return padRight ? null : new Source(false, i);
                }
            }
            return null;
        }

        /**
         * Read the left input into {@code replay} while it fits the spill threshold and the memory budget. True when it
         * all fit, so the join builds on it; false leaves what was read in {@code replay} to be probed first by the
         * usual right-side build.
         */
        private Result<Boolean, ErrorDetails> fill(final List<Batch> replay) {
            var bytes = 0L;
            while (true) {
                final var pulled = left.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    return Result.ok(true);
                }
                final var usage = next.get().memory();
                replay.add(next.get());
                bytes += usage;
                final var reserved = reservation.reserve(usage);
                if (!reserved || plan.options().spills() && bytes > plan.options().threshold()) {
                    reservation.release();
                    return Result.ok(false);
                }
            }
        }

        /**
         * Read the right side and build on it, or partition both sides past the threshold: the equi-join part of
         * the join.
         */
        private Result<Void, ErrorDetails> grace(final Replay probe) {
            var gathers = gathers(false, true);
            final var buffer = new ArrayList<Batch>();
            var bytes = 0L;
            var rows = 0L;
            var nulls = false;
            List<Spill> builds = null;
            List<Spill> probes = null;
            while (true) {
                final var pulled = right.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    break;
                }
                final var batch = next.get();
                rows += batch.rows();
                final var gathered = gather(gathers, batch, rightKeys);
                if (!gathered.ok()) {
                    return gathered;
                }
                // `x NOT IN (S)` is UNKNOWN for every row when S holds a null: a property of the whole build side,
                // which no partition can decide, so it is tracked while the build side is read.
                if (type == LogicalPlan.Join.Type.ANTI_NULL_AWARE && !nulls) {
                    final var columns = columns(batch, rightKeys);
                    if (!(columns instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                        return columns.cast();
                    }
                    for (var j = 0; j < batch.rows() && !nulls; j++) {
                        nulls = key(values, rights, j) == null;
                    }
                }
                if (builds == null) {
                    if (!reservation.over(bytes, batch.memory(), limit)) {
                        buffer.add(batch);
                        bytes += batch.memory();
                        continue;
                    }
                    // FANOUT always: spilling starts as the buffered bytes would pass the reservation, which the
                    // threshold bounds, so a count from bytes over the threshold is never above it.
                    builds = spills.open(FANOUT, Batch.schema(batch.columns(), right.schema()));
                    probes = spills.open(FANOUT, left.schema());
                    // Spilling: the build's keys filter the probe rows before they are written, though no scan takes
                    // them: every key, those a scan takes gathered already, the others gathered from here, the rows
                    // read so far first.
                    final var added = added(gathers);
                    if (added != null) {
                        if (gathers == null) {
                            gathers = new Narrowing.Gather[added.length];
                        }
                        for (var j = 0; j < added.length; j++) {
                            if (added[j] != null) {
                                gathers[j] = added[j];
                            }
                        }
                        final var read = new ArrayList<>(buffer);
                        read.add(batch);
                        for (final var each : read) {
                            final var filled = gather(added, each, rightKeys);
                            if (!filled.ok()) {
                                return filled;
                            }
                        }
                    }
                    for (final var buffered : buffer) {
                        final var routed = route(buffered, builds, rightKeys, rights, 0);
                        if (!routed.ok()) {
                            return routed;
                        }
                    }
                    // The buffered build rows are on disk now.
                    buffer.clear();
                    reservation.release();
                }
                final var routed = route(batch, builds, rightKeys, rights, 0);
                if (!routed.ok()) {
                    return routed;
                }
            }
            // The build is read: its keys narrow the probe side before it is.
            hand(gathers, left, leftKeys);
            if (type == LogicalPlan.Join.Type.ANTI_NULL_AWARE) {
                // An empty build makes NOT IN TRUE for every left row, null keys included; a null in it makes it
                // UNKNOWN for every row. Otherwise it is a plain anti join, which partitions.
                if (rows == 0) {
                    tasks.push(new Probe(Stage.ALL, null, null, probe, false, null, null));
                    return Result.ok(null);
                }
                if (nulls) {
                    return Result.ok(null);
                }
            }
            if (builds == null) {
                return whole(buffer, right.schema()).map(build -> {
                    tasks.push(probe(build, probe, padsLeft(), null, null));
                    return null;
                });
            }
            final var narrowings = narrowings(gathers);
            while (true) {
                final var pulled = probe.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    break;
                }
                final var kept = keep(next.get(), narrowings);
                if (!(kept instanceof Ok<Batch, ErrorDetails>(var batch))) {
                    return kept.cast();
                }
                if (batch.rows() == 0) {
                    continue;
                }
                final var routed = route(batch, probes, leftKeys, lefts, 0);
                if (!routed.ok()) {
                    return routed;
                }
            }
            final var built = spills.finish(builds);
            if (!(built instanceof Ok<List<Run>, ErrorDetails>(var buildRuns))) {
                return built.cast();
            }
            final var probed = spills.finish(probes);
            if (!(probed instanceof Ok<List<Run>, ErrorDetails>(var probeRuns))) {
                return probed.cast();
            }
            for (var p = buildRuns.size() - 1; p >= 0; p--) {
                tasks.push(new Partition(buildRuns.get(p), probeRuns.get(p), 0));
            }
            return Result.ok(null);
        }

        /**
         * The fields of the pair schema the residual reads, by index: all of them when it cannot say. Each reference
         * resolves as a batch read does.
         */
        private Result<Void, ErrorDetails> reads() {
            pairs = PhysicalHashJoin.pairs(left.schema(), right.schema());
            return PhysicalHashJoin.reads(pairs, List.of(plan.residual())).map(read -> {
                reads = read;
                return null;
            });
        }

        /**
         * A probe of {@code build}, the right side's rows, by {@code stream}: by key set for a semi or anti join with
         * no residual, else by hash table. {@code pads} says whether unmatched left rows are emitted here;
         * {@code seen} collects the build's keys and {@code bits} each left batch's matched rows, for a block nested
         * loop.
         */
        private Probe probe(final Batch build, final Codec.Reader stream, final boolean pads, final Set<Object> seen,
                            final Map<Integer, boolean[]> bits) {
            final var stage = type.semi() && plan.residual() == null ? Stage.MEMBERS
                    : plan.residual() != null ? Stage.RESIDUAL : Stage.PROBE;
            return new Probe(stage, build, null, stream, pads, seen, bits);
        }

        private boolean padsLeft() {
            return type == LogicalPlan.Join.Type.LEFT || type == LogicalPlan.Join.Type.FULL;
        }

        private boolean padsRight() {
            return type == LogicalPlan.Join.Type.RIGHT || type == LogicalPlan.Join.Type.FULL;
        }

        /**
         * Route the rows of {@code batch} to {@code partitions} by the hash of their join key, salted by
         * {@code salt}. A null key hashes like any other, so it lands in one partition with
         * the other side's null keys, and is then handled as in memory. {@code scales} must be the scales of the side
         * {@code references} read, so routing and matching key alike.
         */
        private Result<Void, ErrorDetails> route(final Batch batch, final List<Spill> partitions,
                                                 final List<Reference> references, final Integer[] scales, final int salt) {
            final var columns = columns(batch, references);
            if (!(columns instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                return columns.cast();
            }
            return Spill.route(batch, partitions, row -> Objects.requireNonNullElse(key(values, scales, row), NULL),
                    salt, Batch.schema(batch.columns(), batch.schema()));
        }

        /**
         * Keep the candidate {@code pairs} (rows of {@code batch} with rows of {@code others}) the residual holds for,
         * marking their rows in {@code hits} and {@code marks} (the other side's matched rows, or null), and emit them
         * unless this is a semi or anti join. Clears {@code pairs}. The candidates count against
         * {@link EngineOptions#pairs} first: a residual that rejects every pair would otherwise run unbounded, since no
         * output reaches the output cap.
         */
        private Result<Void, ErrorDetails> settle(final Batch batch, final List<Column> others, final Pairs pairs,
                                                  final boolean[] hits, final boolean[] marks) {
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
            final var checked = Deadline.check();
            if (!checked.ok()) {
                return checked;
            }
            final var l = pairs.lefts();
            final var r = pairs.rights();
            pairs.clear();
            final var passing = passing(batch.columns(), l, others, r);
            if (!(passing instanceof Ok<BoolMask, ErrorDetails>(var mask))) {
                return passing.cast();
            }
            final var kept = new Pairs();
            for (var k = 0; k < l.length; k++) {
                if (!mask.isTrue(k)) {
                    continue;
                }
                hits[l[k]] = true;
                if (marks != null) {
                    marks[r[k]] = true;
                }
                kept.add(l[k], r[k]);
            }
            return type.semi() ? Result.ok(null) : emit(batch.columns(), others, kept);
        }

        /**
         * The residual over pair {@code k} of row {@code l[k]} of {@code a} with row {@code r[k]} of {@code b}, as one
         * mask over a batch of only the columns it reads: TRUE keeps a pair, NULL and FALSE do not.
         */
        private Result<BoolMask, ErrorDetails> passing(final List<Column> a, final int[] l, final List<Column> b,
                                                       final int[] r) {
            final var width = a.size();
            final var columns = new ArrayList<Column>(reads.size());
            final var fields = new ArrayList<Field>(reads.size());
            for (final int index : reads) {
                columns.add(index < width ? Kernels.gather(a.get(index), l) : Kernels.gather(b.get(index - width), r));
                fields.add(pairs.get(index));
            }
            return plan.residual().mask(new Batch(columns, new Schema(fields), l.length));
        }

        /**
         * The left rows of {@code batch} that {@code hits} says to emit once every pair is known: the matched ones for
         * a semi join, the unmatched ones for an anti join, and the unmatched ones null-padded for a LEFT or FULL join.
         */
        private Result<Void, ErrorDetails> rest(final Batch batch, final boolean[] hits) {
            final var keep = type == LogicalPlan.Join.Type.SEMI;
            final var rows = new Pairs();
            for (var i = 0; i < batch.rows(); i++) {
                if (hits[i] == keep) {
                    rows.add(i, -1);
                }
            }
            if (rows.size() == 0) {
                return Result.ok(null);
            }
            if (type.semi()) {
                return only(batch, rows.lefts());
            }
            return emit(batch.columns(), rightEmpty, rows);
        }

        private Result<Void, ErrorDetails> emit(final List<Column> a, final List<Column> b, final Pairs pairs) {
            return emit(a, b, pairs, false);
        }

        /**
         * Queue the joined batch of {@code pairs} (rows of {@code a} with rows of {@code b}) and clear them, first
         * counting them against the output cap; {@code swapped} says the right rows are the probe's (a build on the
         * left).
         */
        private Result<Void, ErrorDetails> emit(final List<Column> a, final List<Column> b, final Pairs pairs,
                                                final boolean swapped) {
            if (pairs.size() == 0) {
                return Result.ok(null);
            }
            final var l = pairs.lefts();
            final var r = pairs.rights();
            pairs.clear();
            final var counted = count(swapped ? r : l);
            if (!counted.ok()) {
                return counted;
            }
            return assemble(a, b, l, r).map(batch -> {
                queue.add(batch);
                return null;
            });
        }

        /**
         * Rows {@code indices} of the left {@code batch}, as a semi or anti join emits them.
         */
        private Result<Void, ErrorDetails> only(final Batch batch, final int[] indices) {
            queue.add(new Batch(batch.gather(indices).columns(), schema, indices.length));
            return Result.ok(null);
        }

        /**
         * Count the output rows past one for each probe row, whose rows of the pairs are {@code rows} (each row's
         * pairs together): only a join whose output can exceed its input, a many-to-many or a cross join, is held to
         * the output cap, as the result's own cap is the caller's. Past it, {@link Kind#LIMIT} naming the join.
         */
        private Result<Void, ErrorDetails> count(final int[] rows) {
            if (cap == null) {
                return Result.ok(null);
            }
            var extra = 0;
            for (var k = 1; k < rows.length; k++) {
                if (rows[k] >= 0 && rows[k] == rows[k - 1]) {
                    extra++;
                }
            }
            emitted += extra;
            if (emitted > cap) {
                return Result.fail(Kind.LIMIT, type.name() + " JOIN exceeds maxOutputRows=" + cap);
            }
            return Result.ok(null);
        }

        /**
         * The left columns at {@code l} and the right ones at {@code r} (a negative index is a null row), without the
         * dropped right keys, then the own key columns; a merged key holds the left key for INNER and LEFT, the right
         * for RIGHT, the two coalesced for FULL, in their common type.
         */
        private Result<Batch, ErrorDetails> assemble(final List<Column> a, final List<Column> b, final int[] l,
                                                     final int[] r) {
            final var out = new ArrayList<Column>(schema.size());
            for (final int i : order) {
                final var gathered = Kernels.gather(a.get(i), l);
                final var twin = merged.get(i);
                if (twin == null) {
                    out.add(gathered);
                    continue;
                }
                final var key = key(gathered, Kernels.gather(b.get(twin), r), left.schema().get(i),
                        right.schema().get(twin), schema.get(out.size()));
                if (!(key instanceof Ok<Column, ErrorDetails>(var column))) {
                    return key.cast();
                }
                out.add(column);
            }
            for (var j = 0; j < b.size(); j++) {
                if (!drop.contains(j)) {
                    out.add(Kernels.gather(b.get(j), r));
                }
            }
            for (final var source : owned) {
                final var column = source.left() ? Kernels.gather(a.get(source.index()), l)
                        : Kernels.gather(b.get(source.index()), r);
                out.add(Kernels.rename(column, column.name() + OWN));
            }
            return Result.ok(new Batch(out, schema, l.length));
        }

        /**
         * The merged key of the left key {@code first} (of field {@code from}) and the right key {@code second} (of
         * field {@code other}) as field {@code to}: the left key for INNER and LEFT, the right for RIGHT, the left
         * else the right for FULL.
         */
        private Result<Column, ErrorDetails> key(final Column first, final Column second, final Field from,
                                                 final Field other, final Field to) {
            final var same = from.type() == to.type() && Objects.equals(from.scale(), to.scale());
            if (same && type != LogicalPlan.Join.Type.RIGHT && type != LogicalPlan.Join.Type.FULL) {
                return Result.ok(first);
            }
            final var aligned = PhysicalUnion.align(first, from, to);
            if (!(aligned instanceof Ok<Column, ErrorDetails>(var a))) {
                return aligned;
            }
            final var realigned = PhysicalUnion.align(second, other, to);
            if (!(realigned instanceof Ok<Column, ErrorDetails>(var b))) {
                return realigned;
            }
            final var values = new ArrayList<Object>(a.size());
            for (var k = 0; k < a.size(); k++) {
                values.add(switch (type) {
                    case RIGHT -> b.value(k);
                    case FULL -> a.isNull(k) ? b.value(k) : a.value(k);
                    default -> a.value(k);
                });
            }
            return Kernels.values(first.name(), to.type(), values);
        }

        /**
         * The join key of {@code row}: the canonical value of a one-column key, or a {@link Key} of the parts of a
         * composite one; null when any part is null, since a null never equi-matches, unless that part is
         * {@link Equality#safe}, where it is a null part of the key. A binary or nested value keys by content and a
         * decimal by value at its side's scale.
         */
        private Object key(final List<Column> columns, final Integer[] scales, final int row) {
            return key(columns, scales, safe, row);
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
                keys.release();
                return Result.ok(null);
            });
            steps.add(spills::release);
            final var released = Operator.release(steps);
            if (!released.ok()) {
                LOGGER.warn("Failed to remove a join's spill files: {}", released.error().message());
            }
            tasks.clear();
            queue.clear();
            done = true;
        }

        /**
         * The probe of one built side by a stream of the other. Each step reads one streamed batch; at the
         * end, a RIGHT or FULL join emits the build rows no pair matched.
         */
        private final class Probe implements Task {

            private final Stage stage;
            // The built side's rows: the right side's, or the left side's for SWAPPED.
            private final Batch build;
            private final Codec.Reader stream;
            // Whether unmatched left rows are emitted here: false in a block nested loop, which settles them once.
            private final boolean pads;
            // For a block nested loop: the build's keys, collected; each left batch's matched rows, by ordinal, merged
            // across blocks, the rows that depend on the whole build then left to the loop.
            private final Set<Object> seen;
            private final Map<Integer, boolean[]> bits;
            private Set<Object> members;
            // The build's one integer key's distinct values, or null for the boxed key set alone; the boxed set is
            // made when these are not, or for the first streamed batch of another form.
            private Members integers;
            // The build's rows chained by their typed keys, or null for the boxed table alone; the boxed table is
            // made when the chain is not, or for the first probe batch the chain cannot read.
            private ChainTable chain;
            private Map<Object, List<Integer>> table;
            private boolean[] matched;
            private boolean ready;
            private int ordinal;

            Probe(final Stage stage, final Batch build, final Set<Object> members, final Codec.Reader stream,
                  final boolean pads, final Set<Object> seen, final Map<Integer, boolean[]> bits) {
                this.stage = stage;
                this.build = build;
                this.members = members;
                this.stream = stream;
                this.pads = pads;
                this.seen = seen;
                this.bits = bits;
            }

            @Override
            public Result<Boolean, ErrorDetails> step() {
                if (!ready) {
                    ready = true;
                    final var prepared = prepare();
                    if (!prepared.ok()) {
                        return prepared.cast();
                    }
                }
                final var pulled = stream.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    return matched == null ? Result.ok(true) : unmatched().map(ignored -> true);
                }
                final var batch = next.get();
                final var joined = switch (stage) {
                    case PROBE -> probe(batch);
                    case RESIDUAL -> residual(batch);
                    case MEMBERS -> members(batch);
                    case ALL -> all(batch);
                    case SWAPPED -> swapped(batch);
                };
                return joined.map(ignored -> false);
            }

            /**
             * Hash the build side, or gather its key set.
             */
            private Result<Void, ErrorDetails> prepare() {
                return switch (stage) {
                    case SWAPPED -> chain(leftKeys, lefts);
                    case PROBE, RESIDUAL -> chain(rightKeys, rights).map(ignored -> {
                        if (seen != null) {
                            seen.addAll(table.keySet());
                        }
                        matched = padsRight() ? new boolean[build.rows()] : null;
                        return null;
                    });
                    case MEMBERS -> members == null ? integers() : Result.ok(null);
                    case ALL -> Result.ok(null);
                };
            }

            /**
             * Chain the build's rows by their typed keys into {@link #chain}: not for keys {@link #boxed} refuses, a
             * part of a type with no lane, a build with no lane form, or a block nested loop that collects the build's
             * keys; those hash the boxed keys.
             */
            private Result<Void, ErrorDetails> chain(final List<Reference> references, final Integer[] scales) {
                if (seen != null) {
                    Choice.note("join", false, "the build's keys are collected");
                    return hash(references, scales);
                }
                if (boxed != null) {
                    Choice.note("join", false, boxed);
                    return hash(references, scales);
                }
                final var columns = columns(build, references);
                if (!(columns instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                    return columns.cast();
                }
                for (final var column : values) {
                    if (!KeyTable.joins(column.type(), null)) {
                        Choice.note("join", false, "a " + column.type() + " key has no lane");
                        return hash(references, scales);
                    }
                }
                chain = ChainTable.of(values, skips);
                if (chain == null) {
                    Choice.note("join", false, "the build has no lane form");
                    return hash(references, scales);
                }
                Choice.note("join", true, "every key has a lane");
                return Deadline.check();
            }

            /**
             * The chained probe of a streamed batch's key {@code columns}, or null when there is no chain or the batch
             * has no lane form, its rows then probing the boxed table, made once.
             */
            private Result<ChainProbe, ErrorDetails> typed(final List<Column> columns) {
                if (chain != null) {
                    final var probe = chain.probe(columns);
                    if (probe != null) {
                        return Result.ok(probe);
                    }
                    Choice.note("join", false, "a probe batch has no lane form");
                }
                if (table != null) {
                    return Result.ok(null);
                }
                final var hashed = stage == Stage.SWAPPED ? hash(leftKeys, lefts) : hash(rightKeys, rights);
                return hashed.map(ignored -> null);
            }

            /**
             * Hash the build's rows by key into {@link #table}; a row with a null key part is not indexed.
             */
            private Result<Void, ErrorDetails> hash(final List<Reference> references, final Integer[] scales) {
                final var columns = columns(build, references);
                if (!(columns instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                    return columns.cast();
                }
                table = new HashMap<>();
                for (var j = 0; j < build.rows(); j++) {
                    // One loop over the whole build side.
                    final var checked = Deadline.check(j);
                    if (!checked.ok()) {
                        return checked;
                    }
                    final var key = key(values, scales, j);
                    if (key != null) {
                        table.computeIfAbsent(key, ignored -> new ArrayList<>()).add(j);
                    }
                }
                return Result.ok(null);
            }

            /**
             * The build's distinct keys into {@link #integers} when it can: one key, not null-safe, both sides at one
             * scale, the build's column of integers or of a type held as integers; else into the boxed
             * {@link #members}.
             */
            private Result<Void, ErrorDetails> integers() {
                final var reason = leftKeys.size() != 1 ? "a composite key" : safe[0] ? "a null-safe key"
                        : !Objects.equals(lefts[0], rights[0]) ? "the sides' scales differ" : null;
                if (reason != null) {
                    Choice.note("semi", false, reason);
                    return gather();
                }
                final var columns = columns(build, rightKeys);
                if (!(columns instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                    return columns.cast();
                }
                final var view = Members.view(values.getFirst());
                if (view == null) {
                    Choice.note("semi", false, "the build has no integer form");
                    return gather();
                }
                integers = Members.of(view);
                Choice.note("semi", true, "one integer key");
                return Result.ok(null);
            }

            /**
             * The build's distinct keys into {@link #members}; a null key matches nothing.
             */
            private Result<Void, ErrorDetails> gather() {
                final var columns = columns(build, rightKeys);
                if (!(columns instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                    return columns.cast();
                }
                members = new HashSet<>();
                for (var j = 0; j < build.rows(); j++) {
                    final var key = key(values, rights, j);
                    if (key != null) {
                        members.add(key);
                    }
                }
                return Result.ok(null);
            }

            /**
             * An equi-join without a residual: each left row with its key's build rows, in build order, then the
             * batch's unmatched left rows null-padded when {@link #pads}, after the matched ones.
             */
            private Result<Void, ErrorDetails> probe(final Batch batch) {
                final var columns = columns(batch, leftKeys);
                if (!(columns instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                    return columns.cast();
                }
                final var typed = typed(values);
                if (!(typed instanceof Ok<ChainProbe, ErrorDetails>(var chained))) {
                    return typed.cast();
                }
                if (chained != null) {
                    return probe(batch, chained);
                }
                final var pairs = new Pairs();
                final var padded = new Pairs();
                for (var i = 0; i < batch.rows(); i++) {
                    final var key = key(values, lefts, i);
                    final var rows = key == null ? null : table.get(key);
                    if (rows == null) {
                        if (pads) {
                            padded.add(i, -1);
                        }
                        continue;
                    }
                    for (final var j : rows) {
                        pairs.add(i, j);
                        if (matched != null) {
                            matched[j] = true;
                        }
                        // Flush inside the match loop: one hot key can make many batches of pairs.
                        if (pairs.size() >= SIZE) {
                            final var flushed = emit(batch.columns(), build.columns(), pairs);
                            if (!flushed.ok()) {
                                return flushed;
                            }
                        }
                    }
                }
                final var flushed = emit(batch.columns(), build.columns(), pairs);
                return flushed.ok() ? emit(batch.columns(), build.columns(), padded) : flushed;
            }

            /**
             * {@link #probe(Batch)} on the chain: the pairs a batch of them at a time, resuming mid-row, then the
             * batch's unmatched left rows null-padded when {@link #pads}.
             */
            private Result<Void, ErrorDetails> probe(final Batch batch, final ChainProbe chained) {
                final var hits = pads ? new boolean[batch.rows()] : null;
                final var pairs = new Pairs();
                while (!chained.done()) {
                    if (pairs.fill(chained, false, SIZE)) {
                        pairs.mark(hits, matched);
                        final var flushed = emit(batch.columns(), build.columns(), pairs);
                        if (!flushed.ok()) {
                            return flushed;
                        }
                    }
                }
                pairs.mark(hits, matched);
                final var flushed = emit(batch.columns(), build.columns(), pairs);
                if (!flushed.ok() || hits == null) {
                    return flushed;
                }
                final var padded = new Pairs();
                for (var i = 0; i < hits.length; i++) {
                    if (!hits[i]) {
                        padded.add(i, -1);
                    }
                }
                return emit(batch.columns(), build.columns(), padded);
            }

            /**
             * An equi-join with a residual: the candidate pairs the keys match, kept where the residual is TRUE. A
             * row counts as matched only through a kept pair.
             */
            private Result<Void, ErrorDetails> residual(final Batch batch) {
                final var columns = columns(batch, leftKeys);
                if (!(columns instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                    return columns.cast();
                }
                final var typed = typed(values);
                if (!(typed instanceof Ok<ChainProbe, ErrorDetails>(var chained))) {
                    return typed.cast();
                }
                final var hits = new boolean[batch.rows()];
                final var pairs = new Pairs();
                while (chained != null && !chained.done()) {
                    if (pairs.fill(chained, false, SIZE)) {
                        final var settled = settle(batch, build.columns(), pairs, hits, matched);
                        if (!settled.ok()) {
                            return settled;
                        }
                    }
                }
                for (var i = 0; chained == null && i < batch.rows(); i++) {
                    final var key = key(values, lefts, i);
                    final var rows = key == null ? null : table.get(key);
                    if (rows == null) {
                        continue;
                    }
                    for (final var j : rows) {
                        pairs.add(i, j);
                        if (pairs.size() >= SIZE) {
                            final var settled = settle(batch, build.columns(), pairs, hits, matched);
                            if (!settled.ok()) {
                                return settled;
                            }
                        }
                    }
                }
                final var settled = settle(batch, build.columns(), pairs, hits, matched);
                if (!settled.ok()) {
                    return settled;
                }
                if (bits != null) {
                    bits.merge(ordinal++, hits, (into, more) -> {
                        for (var i = 0; i < into.length; i++) {
                            into[i] |= more[i];
                        }
                        return into;
                    });
                    return Result.ok(null);
                }
                return type.semi() || pads ? rest(batch, hits) : Result.ok(null);
            }

            /**
             * A semi or anti join with no residual: each left row by whether its key is in the build's key set. SEMI
             * emits a row whose key is a member; ANTI ({@code NOT EXISTS}) one whose key is not, a null key
             * included; and {@code NOT IN} one whose key is not null and not a member, a null key being UNKNOWN.
             */
            private Result<Void, ErrorDetails> members(final Batch batch) {
                final var columns = columns(batch, leftKeys);
                if (!(columns instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                    return columns.cast();
                }
                if (integers != null) {
                    // A batch of the build's form in one loop over its integers.
                    final var view = Members.view(values.getFirst());
                    if (view != null && view.domain() == integers.domain()) {
                        final var rows = new int[batch.rows()];
                        final var count = integers.select(view.values(), view.nulls(),
                                type == LogicalPlan.Join.Type.SEMI, type == LogicalPlan.Join.Type.ANTI, rows);
                        return count == 0 ? Result.ok(null) : only(batch, Arrays.copyOf(rows, count));
                    }
                    Choice.note("semi", false, "a probe batch of another form");
                    if (members == null) {
                        final var gathered = gather();
                        if (!gathered.ok()) {
                            return gathered;
                        }
                    }
                }
                final var rows = new Pairs();
                for (var i = 0; i < batch.rows(); i++) {
                    final var key = key(values, lefts, i);
                    final var member = key != null && members.contains(key);
                    final var emit = switch (type) {
                        case SEMI -> member;
                        case ANTI -> !member;
                        default -> key != null && !member;
                    };
                    if (emit) {
                        rows.add(i, -1);
                    }
                }
                return rows.size() == 0 ? Result.ok(null) : only(batch, rows.lefts());
            }

            /**
             * Every left row: {@code x NOT IN (empty)} is TRUE for each.
             */
            private Result<Void, ErrorDetails> all(final Batch batch) {
                if (batch.rows() == 0) {
                    return Result.ok(null);
                }
                queue.add(new Batch(batch.columns(), schema, batch.rows()));
                return Result.ok(null);
            }

            /**
             * An inner join built on the left: each right row with its key's left rows.
             */
            private Result<Void, ErrorDetails> swapped(final Batch batch) {
                final var columns = columns(batch, rightKeys);
                if (!(columns instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                    return columns.cast();
                }
                final var typed = typed(values);
                if (!(typed instanceof Ok<ChainProbe, ErrorDetails>(var chained))) {
                    return typed.cast();
                }
                final var pairs = new Pairs();
                while (chained != null && !chained.done()) {
                    if (pairs.fill(chained, true, SIZE)) {
                        final var flushed = emit(build.columns(), batch.columns(), pairs, true);
                        if (!flushed.ok()) {
                            return flushed;
                        }
                    }
                }
                for (var i = 0; chained == null && i < batch.rows(); i++) {
                    final var key = key(values, rights, i);
                    final var rows = key == null ? null : table.get(key);
                    if (rows == null) {
                        continue;
                    }
                    for (final var j : rows) {
                        pairs.add(j, i);
                        if (pairs.size() >= SIZE) {
                            final var flushed = emit(build.columns(), batch.columns(), pairs, true);
                            if (!flushed.ok()) {
                                return flushed;
                            }
                        }
                    }
                }
                return emit(build.columns(), batch.columns(), pairs, true);
            }

            /**
             * The build rows no pair matched, null-padded on the left, after the last left batch (RIGHT, FULL).
             */
            private Result<Void, ErrorDetails> unmatched() {
                final var pairs = new Pairs();
                for (var j = 0; j < matched.length; j++) {
                    if (!matched[j]) {
                        pairs.add(-1, j);
                        if (pairs.size() >= SIZE) {
                            final var flushed = emit(leftEmpty, build.columns(), pairs);
                            if (!flushed.ok()) {
                                return flushed;
                            }
                        }
                    }
                }
                return emit(leftEmpty, build.columns(), pairs);
            }

            @Override
            public void close() {
                stream.close();
            }
        }

        /**
         * One pair of grace partitions. A build partition that fits the threshold (at least {@link #FLOOR}) is probed
         * by its probe partition; one that does not is partitioned again, both sides with one salted hash so matching
         * keys stay together, and at the recursion cap is joined by a block nested loop. A semi or anti join with no
         * residual builds the partition's distinct keys, metered by their bytes, and fails at the cap. Once its probe
         * is done the partition's runs are deleted.
         */
        private final class Partition implements Task {

            private final Run builds;
            private final Run probes;
            private final int depth;
            private boolean waiting;

            Partition(final Run builds, final Run probes, final int depth) {
                this.builds = builds;
                this.probes = probes;
                this.depth = depth;
            }

            @Override
            public Result<Boolean, ErrorDetails> step() {
                if (waiting) {
                    keys.release();
                    return spills.delete(builds).then(ignored -> spills.delete(probes)).map(ignored -> true);
                }
                waiting = true;
                final var budget = Math.max(plan.options().threshold(), FLOOR);
                final var deeper = depth < DEPTH;
                if (type.semi() && plan.residual() == null) {
                    final var members = new HashSet<Object>();
                    final var gathered = gather(members, budget);
                    if (!(gathered instanceof Ok<Boolean, ErrorDetails>(var fits))) {
                        return gathered;
                    }
                    if (fits) {
                        // The partition keeps the boxed key set it metered (a KeySet), never the integer members.
                        Choice.note("semi", false, "a spilled partition's key set");
                        return probes.read().map(reader -> {
                            tasks.push(new Probe(Stage.MEMBERS, null, members, reader, false, null, null));
                            return false;
                        });
                    }
                    // Over budget: the partial set and its reservation are dropped, so the partition is partitioned
                    // again holding neither.
                    members.clear();
                    keys.release();
                    if (hook != null) {
                        hook.accept(members.size());
                    }
                    if (!deeper) {
                        return Result.fail(Kind.LIMIT, "semi/anti join distinct-key set exceeds the memory budget at "
                                + "the repartition cap");
                    }
                } else {
                    final var block = new ArrayList<Batch>();
                    final var bytes = new long[1];
                    // The build is reserved from the shared pool, held while it is probed; a refusal partitions it
                    // one level deeper, as the budget does.
                    final var read = scan(builds, batch -> {
                        block.add(batch);
                        bytes[0] += batch.memory();
                        // Over budget even at the cap: stop short of reading the whole partition.
                        return Result.ok(bytes[0] <= budget && keys.reserve(batch.memory()));
                    });
                    if (!(read instanceof Ok<Boolean, ErrorDetails>(var fits))) {
                        return read;
                    }
                    if (fits) {
                        return whole(block, builds.schema()).then(build -> probes.read().map(reader -> {
                            tasks.push(probe(build, reader, padsLeft(), null, null));
                            return false;
                        }));
                    }
                    block.clear();
                    keys.release();
                    if (!deeper) {
                        // A hot key salting cannot split: the build is read in blocks rather than concatenated.
                        tasks.push(new Loop(builds, probes, budget));
                        return Result.ok(false);
                    }
                }
                return repartition();
            }

            /**
             * The distinct keys of the build partition into {@code members}, each metered by its bytes and reserved
             * from the memory budget; false once they pass {@code budget} or a reservation is denied.
             */
            private Result<Boolean, ErrorDetails> gather(final Set<Object> members, final long budget) {
                final var bytes = new long[1];
                return scan(builds, batch -> {
                    final var columns = columns(batch, rightKeys);
                    if (!(columns instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                        return columns.cast();
                    }
                    for (var j = 0; j < batch.rows(); j++) {
                        final var key = key(values, rights, j);
                        if (key == null || !members.add(key)) {
                            continue;
                        }
                        final var size = Key.bytes(key);
                        bytes[0] += size;
                        if (!keys.reserve(size) || bytes[0] > budget) {
                            return Result.ok(false);
                        }
                    }
                    return Result.ok(true);
                });
            }

            /**
             * Partition both runs again by a hash salted with the next depth, and push the children's joins.
             */
            private Result<Boolean, ErrorDetails> repartition() {
                final var salt = depth + 1;
                final var builders = spills.open(FANOUT, builds.schema());
                final var routed = scan(builds, batch -> route(batch, builders, rightKeys, rights, salt)
                        .map(ignored -> true));
                if (!routed.ok()) {
                    return routed;
                }
                final var probers = spills.open(FANOUT, probes.schema());
                final var probed = scan(probes, batch -> route(batch, probers, leftKeys, lefts, salt)
                        .map(ignored -> true));
                if (!probed.ok()) {
                    return probed;
                }
                final var built = spills.finish(builders);
                if (!(built instanceof Ok<List<Run>, ErrorDetails>(var buildRuns))) {
                    return built.cast();
                }
                final var finished = spills.finish(probers);
                if (!(finished instanceof Ok<List<Run>, ErrorDetails>(var probeRuns))) {
                    return finished.cast();
                }
                for (var p = FANOUT - 1; p >= 0; p--) {
                    tasks.push(new Partition(buildRuns.get(p), probeRuns.get(p), salt));
                }
                // The children hold every row now, so this partition's runs go at once.
                return spills.delete(builds).then(ignored -> spills.delete(probes)).map(ignored -> true);
            }

            @Override
            public void close() {
            }
        }

        /**
         * The block nested loop of a partition too large at the recursion cap (a hot key salting cannot split). Each
         * step reads one block of the build run, up to {@code budget} bytes, and pushes the probe of the whole probe
         * run against it, which emits the pairs and the block's unmatched build rows. A left row's fate (unmatched,
         * semi, anti) depends on every block, so it is settled in one more pass ({@link Pass}): by the build's distinct
         * keys without a residual, by each probe row's matched bit, merged across the blocks, with one.
         */
        private final class Loop implements Task {

            private final Run builds;
            private final Run probes;
            private final long budget;
            private final Set<Object> seen;
            private final Map<Integer, boolean[]> bits;
            private Codec.Reader reader;
            // The build batch that would have passed the last block's budget, the first of the next.
            private Batch pending;
            private boolean ending;

            Loop(final Run builds, final Run probes, final long budget) {
                this.builds = builds;
                this.probes = probes;
                this.budget = budget;
                this.bits = plan.residual() != null ? new HashMap<>() : null;
                this.seen = plan.residual() == null && padsLeft() ? new HashSet<>() : null;
            }

            @Override
            public Result<Boolean, ErrorDetails> step() {
                if (ending) {
                    return Result.ok(true);
                }
                if (reader == null) {
                    final var opened = builds.read();
                    if (!(opened instanceof Ok<Codec.Reader, ErrorDetails>(var value))) {
                        return opened.cast();
                    }
                    reader = value;
                }
                // The block being probed is reserved from the shared pool, in the partition's share, while it is.
                // The last block's probe is done. A block's first batch is held unreserved when the pool
                // refuses even that, as one batch is the smallest block.
                keys.release();
                final var block = new ArrayList<Batch>();
                var bytes = 0L;
                if (pending != null) {
                    keys.reserve(pending.memory());
                    block.add(pending);
                    bytes = pending.memory();
                    pending = null;
                }
                while (true) {
                    final var pulled = reader.next();
                    if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                        return pulled.cast();
                    }
                    if (next.isEmpty()) {
                        break;
                    }
                    final var batch = next.get();
                    final var fits = bytes + batch.memory() <= budget && keys.reserve(batch.memory());
                    if (!fits && !block.isEmpty()) {
                        pending = batch;
                        break;
                    }
                    block.add(batch);
                    bytes += batch.memory();
                }
                if (block.isEmpty()) {
                    close();
                    ending = true;
                    final var deferred = plan.residual() != null ? type.semi() || padsLeft() : seen != null;
                    return deferred ? probes.read().map(opened -> {
                        tasks.push(new Pass(opened, seen, bits));
                        return false;
                    }) : Result.ok(true);
                }
                return whole(block, builds.schema()).then(build -> probes.read().map(opened -> {
                    tasks.push(probe(build, opened, false, seen, bits));
                    return false;
                }));
            }

            @Override
            public void close() {
                keys.release();
                if (reader != null) {
                    reader.close();
                    reader = null;
                }
            }
        }

        /**
         * The last pass of a block nested loop over the probe run: each left row whose key is null or no block held
         * (LEFT, FULL), or, with a residual, each left row its merged matched bits settle.
         */
        private final class Pass implements Task {

            private final Codec.Reader reader;
            private final Set<Object> seen;
            private final Map<Integer, boolean[]> bits;
            private int ordinal;

            Pass(final Codec.Reader reader, final Set<Object> seen, final Map<Integer, boolean[]> bits) {
                this.reader = reader;
                this.seen = seen;
                this.bits = bits;
            }

            @Override
            public Result<Boolean, ErrorDetails> step() {
                final var pulled = reader.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    return Result.ok(true);
                }
                final var batch = next.get();
                if (bits != null) {
                    final var hits = bits.getOrDefault(ordinal++, new boolean[batch.rows()]);
                    return rest(batch, hits).map(ignored -> false);
                }
                final var columns = columns(batch, leftKeys);
                if (!(columns instanceof Ok<List<Column>, ErrorDetails>(var values))) {
                    return columns.cast();
                }
                final var rows = new Pairs();
                for (var i = 0; i < batch.rows(); i++) {
                    final var key = key(values, lefts, i);
                    if (key == null || !seen.contains(key)) {
                        rows.add(i, -1);
                    }
                }
                return emit(batch.columns(), rightEmpty, rows).map(ignored -> false);
            }

            @Override
            public void close() {
                reader.close();
            }
        }

        /**
         * A cross join or a nested loop: each left batch against every batch of the right side, read again for each
         * (from its run once it spilled). A cross join pairs every row with every row; a nested loop compares each
         * pair under the residual, so a left batch's unmatched, semi and anti rows are settled when the right side is
         * read through, and a RIGHT or FULL join's unmatched right rows, by each right batch's matched bits, after the
         * last left batch. Comparing more than {@link EngineOptions#pairs} pairs is {@link Kind#LIMIT}.
         */
        private final class Cross implements Task {

            private final Side side;
            private final boolean loop;
            // For a RIGHT or FULL nested loop, each right batch's matched rows, by its ordinal in the side.
            private final Map<Integer, boolean[]> bits;
            private Batch current;
            private boolean[] hits;
            private Codec.Reader reader;
            private int ordinal;
            private boolean ending;

            Cross(final Side side, final boolean loop) {
                this.side = side;
                this.loop = loop;
                this.bits = loop && padsRight() ? new HashMap<>() : null;
            }

            @Override
            public Result<Boolean, ErrorDetails> step() {
                if (reader == null) {
                    final var pulled = left.next();
                    if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                        return pulled.cast();
                    }
                    if (next.isEmpty()) {
                        if (bits == null) {
                            return Result.ok(true);
                        }
                        ending = true;
                    } else {
                        current = next.get();
                        hits = new boolean[current.rows()];
                    }
                    ordinal = 0;
                    return side.read().map(opened -> {
                        reader = opened;
                        return false;
                    });
                }
                final var pulled = reader.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    close();
                    if (ending) {
                        return Result.ok(true);
                    }
                    final var batch = current;
                    current = null;
                    return loop && (type.semi() || padsLeft()) ? rest(batch, hits).map(ignored -> false)
                            : Result.ok(false);
                }
                final var batch = next.get();
                final var index = ordinal++;
                if (ending) {
                    return remaining(batch, bits.get(index)).map(ignored -> false);
                }
                if (!loop) {
                    return cross(batch).map(ignored -> false);
                }
                final var marks = bits == null ? null
                        : bits.computeIfAbsent(index, ignored -> new boolean[batch.rows()]);
                return compare(batch, marks).map(ignored -> false);
            }

            /**
             * The product of the current left batch and {@code batch}, in batches.
             */
            private Result<Void, ErrorDetails> cross(final Batch batch) {
                final var pairs = new Pairs();
                for (var i = 0; i < current.rows(); i++) {
                    for (var j = 0; j < batch.rows(); j++) {
                        pairs.add(i, j);
                        if (pairs.size() >= SIZE) {
                            final var flushed = emit(current.columns(), batch.columns(), pairs);
                            if (!flushed.ok()) {
                                return flushed;
                            }
                        }
                    }
                }
                return emit(current.columns(), batch.columns(), pairs);
            }

            /**
             * Every pair of the current left batch and {@code batch} under the residual, counted against the cap.
             */
            private Result<Void, ErrorDetails> compare(final Batch batch, final boolean[] marks) {
                final var pairs = new Pairs();
                for (var i = 0; i < current.rows(); i++) {
                    for (var j = 0; j < batch.rows(); j++) {
                        pairs.add(i, j);
                        if (pairs.size() >= SIZE) {
                            final var settled = settle(current, batch.columns(), pairs, hits, marks);
                            if (!settled.ok()) {
                                return settled;
                            }
                        }
                    }
                    final var checked = Deadline.check();
                    if (!checked.ok()) {
                        return checked;
                    }
                }
                return settle(current, batch.columns(), pairs, hits, marks);
            }

            /**
             * The rows of a right batch no pair matched, null-padded on the left.
             */
            private Result<Void, ErrorDetails> remaining(final Batch batch, final boolean[] marks) {
                final var pairs = new Pairs();
                for (var j = 0; j < batch.rows(); j++) {
                    if (marks == null || !marks[j]) {
                        pairs.add(-1, j);
                    }
                }
                return emit(leftEmpty, batch.columns(), pairs);
            }

            @Override
            public void close() {
                if (reader != null) {
                    reader.close();
                    reader = null;
                }
            }
        }
    }
}
