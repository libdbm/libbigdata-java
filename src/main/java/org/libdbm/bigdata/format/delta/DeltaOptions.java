package org.libdbm.bigdata.format.delta;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.core.internal.Limits;
import org.libdbm.bigdata.format.parquet.ParquetOptions;
import org.libdbm.bigdata.scan.InvariantEvaluator;
import org.libdbm.bigdata.scan.Sink;
import org.libdbm.bigdata.scan.Source;
import org.libdbm.bigdata.storage.Location;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * How Delta tables are read and written, in one record. The caps, projection, filter and
 * limit of a read come from the scan options. Build options with {@link #builder}, and derive them with
 * {@link #toBuilder}. Options out of range are built, and {@link #check} reports them; every reader and writer entry
 * point returns that Err before touching storage.
 *
 * <p>As a frame, {@code DataFrame.read} reads a Delta table lazily, deletion vectors applied: the log and the schema of
 * the version these options select are read at the call, so a location that is not a Delta table, an unknown version or
 * time, an unsupported protocol, or an unknown column in the scan's projection is an Err then, and the version's files
 * are scanned when a terminal runs: the scan's filter and a later filter skip files by partition values and statistics
 * (a file kept comes back whole), and only the projected columns, or a later {@code select}'s, are read. Without
 * {@link #version} or {@link #asOf}, every terminal reads the version that was latest at the call, so a later commit
 * does not change the frame. A {@link #concurrency} above 1 reads the table at the call, its files in parallel, as
 * {@link DeltaReader#read} does. Its limit keeps the first rows. {@code DataFrame.batches} reads one data file at a
 * time, as {@link DeltaReader#batches} does; a kept batch may hold rows that do not match.
 *
 * <p>{@code DataFrame.write} writes a frame's result as one commit, creating the table on an empty location, and
 * gives the committed version. The table's {@code delta.invariants} are enforced on every row written, with the SQL
 * engine's evaluator when these options carry none (a violation commits nothing, INVALID), and the commit goes through
 * {@link #coordinator}. The result is streamed batch by batch through {@link DeltaWriter}'s streamed write, one Parquet
 * file open per partition, so no result cap applies. The table's schema is the first batch's.
 *
 * @param version       the version read (time travel by version), or null for the latest
 * @param asOf          the commit time read (time travel by time), or null for the latest
 * @param concurrency   how many data files an eager read reads at once, at least 1
 * @param external      whether data and deletion vector paths may leave the table root
 * @param mode          whether a write appends or overwrites
 * @param partitions    the partition columns of a create or overwrite
 * @param maxPartitions the most partitions one write may produce, at least 1, or null for no cap
 * @param time          how a new {@code TIME} column is stored
 * @param retries       how many commit conflicts the default coordinator retries, at least 1
 * @param coordinator   commits a write, or null for the default: {@link DeltaCoordinator#locked} over
 *                      {@link DeltaCoordinator#filesystem} on local storage, else the filesystem loop alone
 * @param invariants    evaluates a table's {@code delta.invariants}, or null to refuse a table declaring them
 * @param orphans       told the staged files a failed write could not remove, or null
 * @param parquet       how the data files are read and written
 * @param v2            whether a write makes the table one of V2 checkpoints ({@code delta.checkpointPolicy=v2} and the
 *                      {@code v2Checkpoint} feature), creating it so or upgrading it in the write's commit; off by default
 */
public record DeltaOptions(Long version, Instant asOf, int concurrency, boolean external, DeltaWriteMode mode,
                           List<String> partitions, Integer maxPartitions, TimeForm time, int retries,
                           DeltaCoordinator coordinator,
                           InvariantEvaluator invariants, Consumer<List<Location>> orphans, ParquetOptions parquet,
                           boolean v2)
        implements Source, Sink<Long> {

    /**
     * Throws {@link NullPointerException} for a missing mode, partition list, time form or Parquet options, and
     * copies the partition list.
     *
     * @param version       the version read, or null
     * @param asOf          the commit time read, or null
     * @param concurrency   how many data files an eager read reads at once
     * @param external      whether data and deletion vector paths may leave the table root
     * @param mode          whether a write appends or overwrites
     * @param partitions    the partition columns of a create or overwrite
     * @param maxPartitions the most partitions one write may produce, or null
     * @param time          how a new {@code TIME} column is stored
     * @param retries       how many commit conflicts the default coordinator retries
     * @param coordinator   commits a write, or null for the default
     * @param invariants    evaluates a table's invariants, or null
     * @param orphans       told the staged files a failed write could not remove, or null
     * @param parquet       how the data files are read and written
     * @param v2            whether a write makes the table one of V2 checkpoints
     */
    public DeltaOptions {
        Objects.requireNonNull(mode, "mode");
        partitions = List.copyOf(partitions);
        Objects.requireNonNull(time, "time");
        Objects.requireNonNull(parquet, "parquet");
    }

    private static Result<Void, ErrorDetails> least(final String name, final long value) {
        return Result.fail(Kind.INVALID, "DeltaOptions." + name + " must be at least 1 (got " + value + ")");
    }

    /**
     * The defaults.
     *
     * @return the default options
     */
    public static DeltaOptions defaults() {
        return builder().build();
    }

    /**
     * A builder starting from the defaults.
     *
     * @return the builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Whether every option is in range: a version not negative, and {@link #concurrency}, {@link #retries} and
     * {@link #maxPartitions} (when set) at least 1. Both {@link #version} and {@link #asOf} may be set: the version
     * wins.
     *
     * @return Ok, or an Err of kind INVALID naming the first option out of range and its value
     */
    public Result<Void, ErrorDetails> check() {
        if (version != null && version < 0) {
            return Result.fail(Kind.INVALID, "DeltaOptions.version must not be negative (got " + version + ")");
        }
        if (concurrency < 1) {
            return least("concurrency", concurrency);
        }
        if (retries < 1) {
            return least("retries", retries);
        }
        if (maxPartitions != null && maxPartitions < 1) {
            return least("maxPartitions", maxPartitions);
        }
        return Result.ok(null);
    }

    /**
     * A builder starting from these options.
     *
     * @return the builder
     */
    public Builder toBuilder() {
        final var builder = new Builder();

        builder.version = version;
        builder.asOf = asOf;
        builder.concurrency = concurrency;
        builder.external = external;
        builder.mode = mode;
        builder.partitions = partitions;
        builder.maxPartitions = maxPartitions;
        builder.time = time;
        builder.retries = retries;
        builder.coordinator = coordinator;
        builder.invariants = invariants;
        builder.orphans = orphans;
        builder.parquet = parquet;
        builder.v2 = v2;
        return builder;
    }

    /**
     * Builds {@link DeltaOptions}.
     */
    public static final class Builder {

        private Long version = null;
        private Instant asOf = null;
        private int concurrency = 1;
        private boolean external = false;
        private DeltaWriteMode mode = DeltaWriteMode.APPEND;
        private List<String> partitions = List.of();
        // The default cap on partitions per write.
        private Integer maxPartitions = Limits.PARTITIONS;
        private TimeForm time = TimeForm.MICROS;
        // The default retries of the filesystem coordinator.
        private int retries = 16;
        private DeltaCoordinator coordinator = null;
        private InvariantEvaluator invariants = null;
        private Consumer<List<Location>> orphans = null;
        private ParquetOptions parquet = ParquetOptions.defaults();
        private boolean v2;

        private Builder() {
        }

        /**
         * Sets {@link DeltaOptions#version}.
         *
         * @param value the version read, or null for the latest
         * @return this builder
         */
        public Builder version(final Long value) {
            version = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#asOf}.
         *
         * @param value the commit time read, or null for the latest
         * @return this builder
         */
        public Builder asOf(final Instant value) {
            asOf = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#concurrency}.
         *
         * @param value how many data files an eager read reads at once
         * @return this builder
         */
        public Builder concurrency(final int value) {
            concurrency = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#external}.
         *
         * @param value whether data and deletion vector paths may leave the table root
         * @return this builder
         */
        public Builder external(final boolean value) {
            external = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#mode}.
         *
         * @param value whether a write appends or overwrites
         * @return this builder
         */
        public Builder mode(final DeltaWriteMode value) {
            mode = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#partitions}.
         *
         * @param value the partition columns of a create or overwrite
         * @return this builder
         */
        public Builder partitions(final List<String> value) {
            partitions = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#maxPartitions}.
         *
         * @param value the most partitions one write may produce, or null for no cap
         * @return this builder
         */
        public Builder maxPartitions(final Integer value) {
            maxPartitions = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#time}.
         *
         * @param value how a new {@code TIME} column is stored
         * @return this builder
         */
        public Builder time(final TimeForm value) {
            time = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#retries}.
         *
         * @param value how many commit conflicts the default coordinator retries
         * @return this builder
         */
        public Builder retries(final int value) {
            retries = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#coordinator}.
         *
         * @param value commits a write, or null for the default
         * @return this builder
         */
        public Builder coordinator(final DeltaCoordinator value) {
            coordinator = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#invariants}.
         *
         * @param value evaluates a table's invariants, or null to refuse a table declaring them
         * @return this builder
         */
        public Builder invariants(final InvariantEvaluator value) {
            invariants = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#orphans}.
         *
         * @param value told the staged files a failed write could not remove, or null
         * @return this builder
         */
        public Builder orphans(final Consumer<List<Location>> value) {
            orphans = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#parquet}.
         *
         * @param value how the data files are read and written
         * @return this builder
         */
        public Builder parquet(final ParquetOptions value) {
            parquet = value;
            return this;
        }

        /**
         * Sets {@link DeltaOptions#v2}.
         *
         * @param value whether a write makes the table one of V2 checkpoints
         * @return this builder
         */
        public Builder v2(final boolean value) {
            v2 = value;
            return this;
        }

        /**
         * The options.
         *
         * @return the options as set
         */
        public DeltaOptions build() {
            return new DeltaOptions(version, asOf, concurrency, external, mode, partitions, maxPartitions, time,
                    retries, coordinator, invariants, orphans, parquet, v2);
        }
    }
}
