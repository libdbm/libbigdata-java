package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.sql.EngineOptions;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * A shared budget for the in-memory buffers of blocking operators. Each blocking operator (sort, hash join, set
 * operation, grouped aggregate) caps its own buffer at the spill threshold; one manager shared across a plan, and
 * across the queries of one engine, bounds their combined footprint. An operator {@link #reserve reserves} before it
 * grows its buffer, spills when the budget is exhausted, and {@link #release releases} when it spills or closes.
 *
 * <p>Reservation is advisory accounting, a counter rather than an allocator, and never blocks. It counts
 * with an atomic, so queries and streams on several threads may share it.
 *
 * <p>The engine's manager is carried as a {@link ScopedValue}, bound while a statement plans and executes and while
 * each batch of a stream is read, and only when spilling is on, so an operator reads it with {@link #reservation}.
 */
public final class MemoryManager {

    private static final ScopedValue<MemoryManager> CURRENT = ScopedValue.newInstance();

    private final long budget;
    private final boolean strict;
    private final AtomicLong used = new AtomicLong();
    private final AtomicLong peak = new AtomicLong();

    /**
     * A manager of {@code budget} bytes.
     *
     * @param budget the bytes every operator sharing the manager may hold at once
     * @param strict true to deny a request larger than the whole budget even when nothing is held, a hard ceiling.
     *               False (the default) reserves it then, so a single oversized batch makes progress
     */
    public MemoryManager(final long budget, final boolean strict) {
        this.budget = budget;
        this.strict = strict;
    }

    /**
     * The manager in force.
     *
     * @return the manager, or empty outside {@link #run}: no shared budget, or spilling off
     */
    public static Optional<MemoryManager> current() {
        return CURRENT.isBound() ? Optional.of(CURRENT.get()) : Optional.empty();
    }

    /**
     * A new, empty reservation against the manager in force, for one operator. Without a manager in force every request
     * succeeds and nothing is counted.
     *
     * @return the reservation
     */
    public static Reservation reservation() {
        return new Reservation(current().orElse(null));
    }

    /**
     * A new, empty reservation for an operator that holds its input with nothing to spill: against the manager in
     * force or, with spilling off and {@link EngineOptions#memory} set, against a budget of the options' own, as a
     * percent LIMIT and SAMPLE hold theirs.
     *
     * @param options the operator's settings
     * @return the reservation
     */
    public static Reservation reservation(final EngineOptions options) {
        if (options.spills() || options.memory() == null) {
            return reservation();
        }
        return new MemoryManager(options.memory(), options.strict()).run(MemoryManager::reservation);
    }

    /**
     * The bytes every operator sharing this manager may hold at once.
     *
     * @return the budget
     */
    public long budget() {
        return budget;
    }

    /**
     * Whether an oversized request is denied even when nothing is held.
     *
     * @return true for a hard ceiling
     */
    public boolean strict() {
        return strict;
    }

    /**
     * The bytes reserved now.
     *
     * @return the bytes
     */
    public long used() {
        return used.get();
    }

    /**
     * The most bytes reserved at once so far.
     *
     * @return the bytes
     */
    public long peak() {
        return peak.get();
    }

    /**
     * Reserve {@code bytes} if they keep the total within the budget, counting them only then. Unless
     * {@link #strict}, a request larger than the whole budget is reserved when nothing else is held.
     *
     * @param bytes the bytes to reserve; nothing is counted for zero or fewer, which always succeed
     * @return whether the bytes were reserved
     */
    public boolean reserve(final long bytes) {
        if (bytes <= 0) {
            return true;
        }
        while (true) {
            final var now = used.get();
            if (bytes > budget - now && (strict || now != 0)) {
                return false;
            }
            if (used.compareAndSet(now, now + bytes)) {
                peak.accumulateAndGet(now + bytes, Math::max);
                return true;
            }
        }
    }

    /**
     * Return {@code bytes} to the budget. The count stops at zero, so releasing twice cannot drive it negative and
     * starve later operators.
     *
     * @param bytes the bytes to return; zero or fewer return nothing
     */
    public void release(final long bytes) {
        if (bytes > 0) {
            used.updateAndGet(now -> Math.max(0, now - bytes));
        }
    }

    /**
     * Run {@code body} with this manager in force for the operators it builds and runs.
     *
     * @param <T>  the body's result type
     * @param body the work to run
     * @return what {@code body} returns
     */
    public <T> T run(final Supplier<T> body) {
        return ScopedValue.where(CURRENT, this).call(body::get);
    }

    /**
     * The bytes one operator holds of a manager's budget, returned together when the operator spills or closes.
     */
    public static final class Reservation {

        private final MemoryManager manager;
        private long held;

        private Reservation(final MemoryManager manager) {
            this.manager = manager;
        }

        /**
         * Reserve {@code bytes} from the manager, holding them here when reserved.
         *
         * @param bytes the bytes
         * @return whether they were reserved; always true without a manager
         */
        public boolean reserve(final long bytes) {
            if (manager == null) {
                return true;
            }
            if (!manager.reserve(bytes)) {
                return false;
            }
            held += Math.max(bytes, 0);
            return true;
        }

        /**
         * Reserve {@code bytes} only within the manager's budget: never as the request past it that {@link #reserve}
         * lets through when nothing is held, which is for a unit that cannot be split.
         *
         * @param bytes the bytes
         * @return whether they were reserved; always true without a manager
         */
        public boolean within(final long bytes) {
            if (manager != null && manager.used() + bytes > manager.budget()) {
                return false;
            }
            return reserve(bytes);
        }

        /**
         * Whether {@code usage} more bytes beside the {@code held} an operator holds pass {@code limit}, or else the
         * manager denies them. Reserves {@code usage} when the limit holds.
         *
         * @param held  the bytes held so far
         * @param usage the bytes to hold more
         * @param limit the most bytes to hold: the spill threshold, or {@link Long#MAX_VALUE} with spilling off
         * @return true when the operator must spill
         */
        public boolean over(final long held, final long usage, final long limit) {
            return held + usage > limit || !reserve(usage);
        }

        /**
         * Return all but {@code kept} of the bytes held, keeping {@code kept} (or all held, if fewer).
         *
         * @param kept the bytes to go on holding
         */
        public void keep(final long kept) {
            if (manager != null && held > kept) {
                manager.release(held - kept);
                held = kept;
            }
        }

        /**
         * Return every byte held. Idempotent.
         */
        public void release() {
            keep(0);
        }

        /**
         * The bytes held.
         *
         * @return the bytes
         */
        public long held() {
            return held;
        }

        /**
         * Whether the manager's budget is a hard ceiling ({@link MemoryManager#strict}).
         *
         * @return whether it is; false without a manager
         */
        public boolean strict() {
            return manager != null && manager.strict();
        }

        /**
         * Return {@code bytes} of those held (or all held, if fewer).
         *
         * @param bytes the bytes to return
         */
        public void release(final long bytes) {
            keep(Math.max(0, held - bytes));
        }
    }
}
