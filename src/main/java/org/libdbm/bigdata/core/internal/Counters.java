package org.libdbm.bigdata.core.internal;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Counts of the work reads do, for tests and benchmarks to check that pruning, projection and footer reuse took
 * effect. The readers run inside {@link #measure} count into this object,
 * through the {@link ScopedValue} it binds, so work measured apart is counted apart and nothing is global. A read
 * outside a measurement counts nowhere. Work a measured read hands to other threads ({@code util.Parallel}, the
 * engine's worker) is bound to the same counters.
 */
public final class Counters {

    private static final ScopedValue<Counters> CURRENT = ScopedValue.newInstance();

    /**
     * Iceberg manifests opened by scan planning; a manifest its manifest-list summaries rule out, or one an engine's
     * cache holds, is not opened.
     */
    public final AtomicLong manifests = new AtomicLong();

    /**
     * Iceberg metadata files parsed for planning; one an engine's cache holds is not parsed again.
     */
    public final AtomicLong metadata = new AtomicLong();

    /**
     * Parquet footers read and parsed: a read given an already-parsed footer adds none.
     */
    public final AtomicLong footers = new AtomicLong();

    /**
     * Parquet row groups a filter pruned.
     */
    public final AtomicLong pruned = new AtomicLong();

    /**
     * The Parquet data pages a page index skipped.
     */
    public final AtomicLong pages = new AtomicLong();

    /**
     * The probe rows a spilled join's runtime filter dropped before partitioning.
     */
    public final AtomicLong dropped = new AtomicLong();

    /**
     * Parquet (row group, column) reads: each row group read adds its number of selected columns.
     */
    public final AtomicLong columns = new AtomicLong();

    /**
     * The partitions of a dataset's listing built ({@code format.dataset.internal.Hive.of}).
     */
    public final AtomicLong hives = new AtomicLong();

    /**
     * The counters the current thread counts into.
     *
     * @return the counters of the innermost {@link #measure}, or null outside one
     */
    public static Counters current() {
        return CURRENT.isBound() ? CURRENT.get() : null;
    }

    /**
     * Counts a Parquet footer read and parsed.
     */
    public static void footer() {
        final var counters = current();
        if (counters != null) {
            counters.footers.incrementAndGet();
        }
    }

    /**
     * Counts the partitions of a dataset's listing built.
     */
    public static void hive() {
        final var counters = current();
        if (counters != null) {
            counters.hives.incrementAndGet();
        }
    }

    /**
     * Counts a Parquet row group a filter pruned.
     */
    public static void prune() {
        final var counters = current();
        if (counters != null) {
            counters.pruned.incrementAndGet();
        }
    }

    /**
     * Counts the probe rows a runtime filter dropped.
     *
     * @param count the rows
     */
    public static void drop(final long count) {
        final var counters = current();
        if (counters != null) {
            counters.dropped.addAndGet(count);
        }
    }

    /**
     * Counts a Parquet data page a page index skipped.
     */
    public static void skip() {
        final var counters = current();
        if (counters != null) {
            counters.pages.incrementAndGet();
        }
    }

    /**
     * Counts the columns of a Parquet row group read.
     *
     * @param count the number of selected columns read
     */
    public static void read(final long count) {
        final var counters = current();
        if (counters != null) {
            counters.columns.addAndGet(count);
        }
    }

    /**
     * Counts an Iceberg metadata file parsed for planning.
     */
    public static void metadata() {
        final var counters = current();
        if (counters != null) {
            counters.metadata.incrementAndGet();
        }
    }

    /**
     * Counts an Iceberg manifest opened by scan planning.
     */
    public static void manifest() {
        final var counters = current();
        if (counters != null) {
            counters.manifests.incrementAndGet();
        }
    }

    /**
     * {@code body}, with every read it runs counted here.
     *
     * @param <R>  the result type
     * @param body the work to measure
     * @return what {@code body} returns
     */
    public <R> R measure(final Supplier<R> body) {
        return ScopedValue.where(CURRENT, this).call(body::get);
    }
}
