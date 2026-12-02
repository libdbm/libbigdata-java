package org.libdbm.bigdata.sql.internal.physical;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.sql.EngineOptions;
import org.libdbm.bigdata.sql.internal.*;
import org.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import org.libdbm.bigdata.sql.internal.spill.Codec;
import org.libdbm.bigdata.sql.internal.spill.Run;
import org.libdbm.bigdata.sql.internal.spill.Session;
import org.libdbm.bigdata.sql.internal.spill.Spill;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.function.Supplier;

/**
 * ORDER BY: an external sort. The input is buffered; while it stays under the spill threshold and the memory manager
 * allows it, it is sorted once, stably, so rows with equal keys keep their input order, and yielded as one batch. Past
 * the threshold, or when the memory manager denies a batch, the buffer is sorted and written to a spill file as a run,
 * and the runs are k-way merged at the end, ties going to the earlier run, so the order is the in-memory sort's.
 *
 * @param input   the rows
 * @param keys    the sort keys, in order
 * @param options the engine's settings, for the spill threshold
 */
public record PhysicalSort(PhysicalPlan input, List<Key> keys, EngineOptions options) implements PhysicalPlan {

    private static final Logger LOGGER = LoggerFactory.getLogger(PhysicalSort.class);

    /**
     * Checks the input and options and copies the keys.
     *
     * @param input   the rows
     * @param keys    the sort keys
     * @param options the engine's settings
     */
    public PhysicalSort {
        Objects.requireNonNull(input, "input");
        keys = List.copyOf(keys);
        Objects.requireNonNull(options, "options");
    }

    /**
     * The key columns of {@code keys} over {@code batch}, one per key.
     *
     * @param keys  the sort keys
     * @param batch the rows
     * @return the columns, or an Err as evaluating a key gives
     */
    static Result<List<Column>, ErrorDetails> evaluate(final List<Key> keys, final Batch batch) {
        final var out = new ArrayList<Column>(keys.size());
        for (final var key : keys) {
            final var column = key.expression().column(batch);
            if (!(column instanceof Ok<Column, ErrorDetails>(var value))) {
                return column.cast();
            }
            out.add(value);
        }
        return Result.ok(out);
    }

    @Override
    public Schema schema() {
        return input.schema();
    }

    @Override
    public OptionalLong estimate() {
        return input.estimate();
    }

    @Override
    public Operator execute() {
        return new Sorter(input.execute(), keys, options);
    }

    /**
     * One sort key. Nulls are placed by {@code nullsFirst} whatever the direction; only the order of values flips for a
     * descending key.
     *
     * @param expression the key
     * @param ascending  true for ASC
     * @param nullsFirst true when nulls sort before every value
     */
    public record Key(PhysicalExpression expression, boolean ascending, boolean nullsFirst) {

        /**
         * Checks the key.
         *
         * @param expression the key
         * @param ascending  true for ASC
         * @param nullsFirst true for NULLS FIRST
         */
        public Key {
            Objects.requireNonNull(expression, "expression");
        }
    }

    /**
     * The sort's iterator: buffers the input, writing the buffer as a sorted run past the spill threshold or
     * when the memory manager denies a batch, then yields the buffer sorted as one batch, or the runs merged.
     */
    private static final class Sorter implements Operator {

        // The most runs merged at once, each holding an open file.
        private static final int FAN = 64;

        private final Operator input;
        private final List<Key> keys;
        private final EngineOptions options;
        private final MemoryManager.Reservation reservation = MemoryManager.reservation();
        // The spill session in force when the sort was built, as a stream reads its batches outside it.
        private final Session session = Session.current().orElse(null);
        // The runs written and not yet deleted, the spill being written and the merges reading: close removes them,
        // so a sort that fails, times out or is closed part way leaves no spill file.
        private final List<Run> runs = new ArrayList<>();
        private final List<Merge> merges = new ArrayList<>();
        private Spill spill;
        // The merge of the runs, once the input is read and spilled.
        private Merge merge;
        private boolean done;

        Sorter(final Operator input, final List<Key> keys, final EngineOptions options) {
            this.input = input;
            this.keys = keys;
            this.options = options;
        }

        @Override
        public Schema schema() {
            return input.schema();
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            final var checked = Deadline.check();
            if (!(checked instanceof Ok<Void, ErrorDetails>)) {
                return checked.cast();
            }
            if (merge != null) {
                return merge.next();
            }
            if (done) {
                return Result.ok(Optional.empty());
            }
            done = true;
            final var buffer = new ArrayList<Batch>();
            var bytes = 0L;
            while (true) {
                final var pulled = input.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled;
                }
                if (next.isEmpty()) {
                    break;
                }
                final var batch = next.get();
                buffer.add(batch);
                bytes += batch.memory();
                // The memory manager is in force only while spilling is on.
                final var reserved = reservation.reserve(batch.memory());
                if (options.spills() && bytes > options.threshold() || !reserved) {
                    final var written = spill(buffer);
                    if (!written.ok()) {
                        return written.cast();
                    }
                    buffer.clear();
                    bytes = 0;
                    reservation.release(); // the run is on disk now
                }
                final var deadline = Deadline.check();
                if (!deadline.ok()) {
                    return deadline.cast();
                }
            }
            if (runs.isEmpty()) {
                if (buffer.isEmpty()) {
                    return Result.ok(Optional.empty());
                }
                final var merged = Batch.concat(buffer, buffer.getFirst().schema());
                if (!(merged instanceof Ok<Batch, ErrorDetails>(var batch))) {
                    return merged.cast();
                }
                return sort(batch).map(Optional::of);
            }
            if (!buffer.isEmpty()) {
                final var written = spill(buffer);
                if (!written.ok()) {
                    return written.cast();
                }
                reservation.release();
            }
            final var combined = combine();
            if (!combined.ok()) {
                return combined.cast();
            }
            merge = new Merge();
            final var opened = merge.open(List.copyOf(runs));
            if (!opened.ok()) {
                return opened.cast();
            }
            return merge.next();
        }

        /**
         * {@code batch} in key order: each key evaluated once, then the rows sorted stably by {@link Ordering}.
         */
        private Result<Batch, ErrorDetails> sort(final Batch batch) {
            final var evaluated = evaluate(keys, batch);
            if (!(evaluated instanceof Ok<List<Column>, ErrorDetails>(var columns))) {
                return evaluated.cast();
            }
            return Ordering.sorted(keys, columns, batch.rows(), "sort").map(batch::gather);
        }

        /**
         * Sort {@code buffer} and write it as one run.
         */
        private Result<Void, ErrorDetails> spill(final List<Batch> buffer) {
            final var merged = Batch.concat(buffer, buffer.getFirst().schema());
            if (!(merged instanceof Ok<Batch, ErrorDetails>(var batch))) {
                return merged.cast();
            }
            final var sorted = sort(batch);
            if (!(sorted instanceof Ok<Batch, ErrorDetails>(var rows))) {
                return sorted.cast();
            }
            // Written under the columns' own types, so the run reads back as it was sorted.
            final var schema = Batch.schema(rows.columns(), rows.schema());
            final var pending = new ArrayDeque<>(List.of(new Batch(rows.columns(), schema, rows.rows())));
            return write(schema, () -> Result.ok(Optional.ofNullable(pending.poll()))).map(_ -> null);
        }

        /**
         * A run of the batches {@code source} gives until it is empty, in the session's directory.
         */
        private Result<Run, ErrorDetails> write(final Schema schema,
                                                final Supplier<Result<Optional<Batch>, ErrorDetails>> source) {
            if (session == null) {
                throw new IllegalStateException("A sort spills only with a spill session in force");
            }
            spill = Spill.open(session.directory(), schema, session.budget());
            while (true) {
                final var pulled = source.get();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    break;
                }
                final var added = spill.add(next.get());
                if (!added.ok()) {
                    return added.cast();
                }
            }
            final var finished = spill.finish();
            spill = null;
            return finished.peek(runs::add);
        }

        /**
         * Past {@link #FAN} runs, merge groups of consecutive runs into larger runs, pass by pass, so the files open at
         * once stay bounded however many runs a contended memory budget produced. Consecutive groups keep the input
         * order, so ties stay stable.
         */
        private Result<Void, ErrorDetails> combine() {
            while (runs.size() > FAN) {
                final var pass = List.copyOf(runs);
                final var next = new ArrayList<Run>();
                for (var start = 0; start < pass.size(); start += FAN) {
                    final var group = pass.subList(start, Math.min(start + FAN, pass.size()));
                    if (group.size() == 1) {
                        next.add(group.getFirst());
                        continue;
                    }
                    final var combined = combine(group);
                    if (!(combined instanceof Ok<Run, ErrorDetails>(var run))) {
                        return combined.cast();
                    }
                    next.add(run);
                }
                runs.clear();
                runs.addAll(next);
            }
            return Result.ok(null);
        }

        /**
         * Merge {@code group} into one new run, then delete its runs.
         */
        private Result<Run, ErrorDetails> combine(final List<Run> group) {
            final var merging = new Merge();
            merges.add(merging);
            final var opened = merging.open(group);
            final var written = opened.ok() ? write(group.getFirst().schema(), merging::next) : opened.<Run>cast();
            merging.close();
            merges.remove(merging);
            if (!written.ok()) {
                return written;
            }
            for (final var old : group) {
                runs.remove(old);
                final var deleted = old.delete();
                if (!deleted.ok()) {
                    return deleted.cast();
                }
            }
            return written;
        }

        @Override
        public void close() {
            final var steps = new ArrayList<Supplier<Result<Void, ErrorDetails>>>();
            // The merges first: a reader stopped part way holds a spill file open.
            if (merge != null) {
                steps.add(() -> {
                    merge.close();
                    return Result.ok(null);
                });
            }
            for (final var merging : List.copyOf(merges)) {
                steps.add(() -> {
                    merging.close();
                    return Result.ok(null);
                });
            }
            steps.add(() -> {
                input.close();
                return Result.ok(null);
            });
            steps.add(() -> {
                reservation.release();
                return Result.ok(null);
            });
            final var open = spill;
            if (open != null) {
                steps.add(() -> {
                    open.close();
                    return Result.ok(null);
                });
            }
            for (final var run : List.copyOf(runs)) {
                steps.add(run::delete);
            }
            final var released = Operator.release(steps);
            if (!released.ok()) {
                LOGGER.warn("Failed to remove a sort's spill files: {}", released.error().message());
            }
            merges.clear();
            runs.clear();
            spill = null;
        }

        /**
         * A k-way merge of sorted runs, a batch of {@link PhysicalTableScan#SIZE} rows at a time.
         * Cursors are ordered by their row's keys and then by their run's position, so a tie goes
         * to the earlier run, and each row costs a logarithm of the runs. Keys compare on each cursor's parts
         * ({@link Ordering#compare}), typed where both are of one form.
         */
        private final class Merge {

            private final List<Cursor> cursors = new ArrayList<>();
            // The cursors with rows left, a binary heap whose first comes first.
            private Cursor[] heap = new Cursor[0];
            private int size;

            /**
             * Open a cursor on each of {@code group}, in order.
             */
            Result<Void, ErrorDetails> open(final List<Run> group) {
                for (var i = 0; i < group.size(); i++) {
                    final var read = group.get(i).read();
                    if (!(read instanceof Ok<Codec.Reader, ErrorDetails>(var reader))) {
                        return read.cast();
                    }
                    final var cursor = new Cursor(i, reader);
                    cursors.add(cursor);
                    final var advanced = cursor.advance();
                    if (!(advanced instanceof Ok<Boolean, ErrorDetails>(var more))) {
                        return advanced.cast();
                    }
                    if (more) {
                        heap = Arrays.copyOf(heap, size + 1);
                        heap[size++] = cursor;
                    } else {
                        reader.close();
                    }
                }
                for (var i = (size >> 1) - 1; i >= 0; i--) {
                    down(i);
                }
                if (size > 0) {
                    final var boxed = Ordering.boxed(heap[0].parts);
                    Choice.note("merge", boxed == null, boxed == null ? "flat words" : boxed);
                }
                return Result.ok(null);
            }

            /**
             * Move the cursor at {@code i} down to where none of its children comes {@link #before} it.
             */
            private void down(final int at) {
                final var cursor = heap[at];
                var i = at;
                while (true) {
                    var child = 2 * i + 1;
                    if (child >= size) {
                        break;
                    }
                    if (child + 1 < size && before(heap[child + 1], heap[child])) {
                        child++;
                    }
                    if (!before(heap[child], cursor)) {
                        break;
                    }
                    heap[i] = heap[child];
                    i = child;
                }
                heap[i] = cursor;
            }

            /**
             * Whether the current row of {@code a} comes before that of {@code b}: by their keys' flat words
             * ({@link Ordering#flat}), a text tied on its first 8 bytes by its bytes in full; by the comparators when
             * either has no words or their forms differ; then the earlier run.
             */
            private boolean before(final Cursor a, final Cursor b) {
                final var x = a.flat;
                final var y = b.flat;
                if (x == null || y == null || !x.forms().equals(y.forms())) {
                    final var comparison = Ordering.compare(keys, a.parts, a.row, b.parts, b.row);
                    return comparison != 0 ? comparison < 0 : a.sequence < b.sequence;
                }
                final var left = x.words();
                final var right = y.words();
                final var stride = keys.size() << 1;
                final var i = a.row * stride;
                final var j = b.row * stride;
                for (var w = 0; w < stride; w++) {
                    final var l = left[i + w];
                    final var r = right[j + w];
                    if (l != r) {
                        return l < r;
                    }
                    // Equal values (not NULLs) of a text key that may tie on its words.
                    final var k = w >> 1;
                    if ((w & 1) == 0 || left[i + w - 1] != 1 || x.exacts()[k] && y.exacts()[k]) {
                        continue;
                    }
                    final var comparison = ((Ordering.Text) a.parts.get(k)).text().compare(a.row,
                            ((Ordering.Text) b.parts.get(k)).text(), b.row);
                    if (comparison != 0) {
                        return keys.get(k).ascending() == comparison < 0;
                    }
                }
                return a.sequence < b.sequence;
            }

            /**
             * The next batch of merged rows, empty once every run is read.
             */
            Result<Optional<Batch>, ErrorDetails> next() {
                final var checked = Deadline.check();
                if (!(checked instanceof Ok<Void, ErrorDetails>)) {
                    return checked.cast();
                }
                // Each output row as (source batch, row), gathered from the batches once the output is full.
                final var batches = new ArrayList<Batch>();
                final var seen = new IdentityHashMap<Batch, Integer>();
                final var sources = new int[PhysicalTableScan.SIZE];
                final var picks = new int[PhysicalTableScan.SIZE];
                var rows = 0;
                // The last row's batch and its index: runs of rows from one batch skip the map.
                Batch last = null;
                var index = -1;
                while (rows < sources.length && size > 0) {
                    final var cursor = heap[0];
                    if (cursor.batch != last) {
                        last = cursor.batch;
                        index = seen.computeIfAbsent(last, batch -> {
                            batches.add(batch);
                            return batches.size() - 1;
                        });
                    }
                    sources[rows] = index;
                    picks[rows] = cursor.row;
                    rows++;
                    // The top cursor moves on, and down the heap in place, or leaves it once its run is read.
                    final var advanced = cursor.advance();
                    if (!(advanced instanceof Ok<Boolean, ErrorDetails>(var more))) {
                        return advanced.cast();
                    }
                    if (!more) {
                        cursor.reader.close();
                        heap[0] = heap[--size];
                        heap[size] = null;
                    }
                    if (size > 1) {
                        down(0);
                    }
                }
                if (rows == 0) {
                    return Result.ok(Optional.empty());
                }
                final var from = Arrays.copyOf(sources, rows);
                final var at = Arrays.copyOf(picks, rows);
                final var schema = input.schema();
                final var columns = new ArrayList<Column>(schema.size());
                for (var j = 0; j < schema.size(); j++) {
                    final var parts = new ArrayList<Column>(batches.size());
                    for (final var batch : batches) {
                        parts.add(batch.columns().get(j));
                    }
                    final var column = Kernels.interleave(parts, from, at);
                    if (!(column instanceof Ok<Column, ErrorDetails>(var value))) {
                        return column.cast();
                    }
                    columns.add(value);
                }
                return Result.ok(Optional.of(new Batch(columns, schema, rows)));
            }

            /**
             * Close every cursor's file. Idempotent.
             */
            void close() {
                for (final var cursor : cursors) {
                    cursor.reader.close();
                }
            }
        }

        /**
         * A read position in one sorted run and its batch's key parts.
         */
        private final class Cursor {

            private final int sequence;
            private final Codec.Reader reader;
            private Batch batch;
            private int row;
            // The key columns of the batch, read once for comparing, and their flat words, null when a key has none.
            private List<Ordering.Part> parts = List.of();
            private Ordering.Flat flat;

            Cursor(final int sequence, final Codec.Reader reader) {
                this.sequence = sequence;
                this.reader = reader;
            }

            /**
             * Move to the next row, reading the next batch as needed; false at the end of the run.
             */
            Result<Boolean, ErrorDetails> advance() {
                if (batch != null && row + 1 < batch.rows()) {
                    row++;
                    return Result.ok(true);
                }
                while (true) {
                    final var read = reader.next();
                    if (!(read instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                        return read.cast();
                    }
                    if (next.isEmpty()) {
                        batch = null;
                        return Result.ok(false);
                    }
                    if (next.get().rows() == 0) {
                        continue;
                    }
                    final var evaluated = evaluate(keys, next.get());
                    if (!(evaluated instanceof Ok<List<Column>, ErrorDetails>(var value))) {
                        return evaluated.cast();
                    }
                    batch = next.get();
                    row = 0;
                    parts = Ordering.parts(value);
                    flat = Ordering.flat(keys, parts, batch.rows());
                    return Result.ok(true);
                }
            }
        }
    }
}
