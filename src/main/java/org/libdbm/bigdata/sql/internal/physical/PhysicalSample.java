package org.libdbm.bigdata.sql.internal.physical;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.core.internal.Doubles;
import org.libdbm.bigdata.core.internal.Limits;
import org.libdbm.bigdata.core.internal.Seeded;
import org.libdbm.bigdata.sql.EngineOptions;
import org.libdbm.bigdata.sql.internal.*;

import java.util.*;

/**
 * A sample. The whole input is buffered, then exactly {@code round(n * fraction)} of its n rows are yielded, chosen by
 * a partial Fisher-Yates shuffle driven by {@link Seeded}, so a seed always picks the same rows, in the same shuffled
 * order. Without a seed the generator is seeded from the clock.
 *
 * <p>The exact count needs n, so the input is held whole: under {@code bytes}, LIMIT past it, and under the shared
 * memory budget, which a sample cannot spill to relieve, so a refused reservation is LIMIT too. With spilling off no
 * budget is shared, and the sample holds its input under the options' {@link EngineOptions#memory} alone, whether or
 * not the other operators may spill.
 *
 * @param input    the rows
 * @param fraction the fraction to keep, from 0 to 1
 * @param seed     the seed, or null for an unpredictable one
 * @param bytes    the byte cap on the buffered input
 * @param options  the engine's settings, for the memory budget with spilling off
 */
public record PhysicalSample(PhysicalPlan input, double fraction, Long seed, long bytes, EngineOptions options)
        implements PhysicalPlan {

    /**
     * Checks the components. Throws {@link IllegalArgumentException} for a fraction outside {@code [0, 1]};
     * {@link #of} reports it as INVALID.
     *
     * @param input    the rows
     * @param fraction the fraction to keep
     * @param seed     the seed, or null
     * @param bytes    the byte cap
     * @param options  the engine's settings
     */
    public PhysicalSample {
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(options, "options");
        if (!(fraction >= 0 && fraction <= 1)) {
            throw new IllegalArgumentException("A sample fraction outside [0, 1]");
        }
    }

    /**
     * A sample of {@code input}, or INVALID {@code sample fraction must be between 0 and 1, got 1.5} for a fraction
     * outside {@code [0, 1]}, NaN included.
     *
     * @param input    the rows
     * @param fraction the fraction to keep
     * @param seed     the seed, or null
     * @param bytes    the byte cap on the buffered input
     * @param options  the engine's settings, for the memory budget with spilling off
     * @return the plan, or the Err
     */
    public static Result<PhysicalPlan, ErrorDetails> of(final PhysicalPlan input, final double fraction,
                                                        final Long seed, final long bytes, final EngineOptions options) {
        if (!(fraction >= 0 && fraction <= 1)) {
            return Result.fail(Kind.INVALID, "sample fraction must be between 0 and 1, got " + Doubles.text(fraction));
        }
        return Result.ok(new PhysicalSample(input, fraction, seed, bytes, options));
    }

    @Override
    public Schema schema() {
        return input.schema();
    }

    @Override
    public OptionalLong estimate() {
        final var rows = input.estimate();
        return rows.isEmpty() ? rows : OptionalLong.of(Math.round(rows.getAsLong() * fraction));
    }

    @Override
    public Operator execute() {
        return new Sampler(this, input.execute());
    }

    /**
     * The sample's iterator: buffers the input, chooses the rows, then yields them in batches.
     */
    private static final class Sampler implements Operator {

        private final PhysicalSample plan;
        private final Operator input;
        // Bytes held from the shared memory budget, or with spilling off from the options' own, returned by close.
        private final MemoryManager.Reservation reservation;
        // The buffered input and the kept row indices in yield order, once chosen.
        private Batch rows;
        private int[] kept;
        private int emitted;

        Sampler(final PhysicalSample plan, final Operator input) {
            this.plan = plan;
            this.input = input;
            this.reservation = MemoryManager.reservation(plan.options());
        }

        @Override
        public Schema schema() {
            return plan.schema();
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            final var checked = Deadline.check();
            if (!(checked instanceof Ok<Void, ErrorDetails>)) {
                return checked.cast();
            }
            if (kept == null) {
                final var chosen = choose();
                if (!chosen.ok()) {
                    return chosen.cast();
                }
            }
            if (emitted >= kept.length) {
                return Result.ok(Optional.empty());
            }
            final var end = Math.min(emitted + PhysicalTableScan.SIZE, kept.length);
            final var batch = rows.gather(Arrays.copyOfRange(kept, emitted, end));
            emitted = end;
            return Result.ok(Optional.of(batch));
        }

        /**
         * Buffer the input and choose the rows to keep.
         */
        private Result<Void, ErrorDetails> choose() {
            final var batches = new ArrayList<Batch>();
            var count = 0L;
            var bytes = 0L;
            while (true) {
                final var pulled = input.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    break;
                }
                final var batch = next.get();
                count += batch.rows();
                bytes += batch.memory();
                final var capped = Limits.enforce(count, bytes, null, plan.bytes(), "sample input");
                if (!capped.ok()) {
                    return capped;
                }
                if (!reservation.reserve(batch.memory())) {
                    return Result.fail(Kind.LIMIT, "sample input exceeds the memory budget");
                }
                batches.add(batch);
                final var deadline = Deadline.check();
                if (!deadline.ok()) {
                    return deadline;
                }
            }
            if (batches.isEmpty()) {
                kept = new int[0];
                return Result.ok(null);
            }
            final var merged = Batch.concat(batches, batches.getFirst().schema());
            if (!(merged instanceof Ok<Batch, ErrorDetails>(var all))) {
                return merged.cast();
            }
            final var size = all.rows();
            final var take = (int) Math.round(size * plan.fraction());
            final var indices = new int[size];
            for (var i = 0; i < size; i++) {
                indices[i] = i;
            }
            // Partial Fisher-Yates: only the indices kept need shuffling.
            final var random = new Seeded(plan.seed() == null ? System.nanoTime() : plan.seed());
            for (var i = 0; i < take; i++) {
                final var j = i + (int) random.next(size - i);
                final var swap = indices[i];
                indices[i] = indices[j];
                indices[j] = swap;
            }
            rows = all;
            kept = Arrays.copyOf(indices, take);
            return Result.ok(null);
        }

        @Override
        public void close() {
            reservation.release();
            rows = null;
            input.close();
        }
    }
}
