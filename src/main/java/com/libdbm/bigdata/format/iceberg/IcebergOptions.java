package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.format.avro.AvroCodec;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.Sink;
import com.libdbm.bigdata.scan.Source;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * How Iceberg tables are read and written: the options of {@link IcebergReader}, {@link IcebergWriter} and
 * {@link IcebergMutations}, in one record. The caps, projection, filter and limit of a read come from the scan options.
 * Build options with {@link #builder}, and derive them with {@link #toBuilder}. Options out of range are built, and
 * {@link #check} reports them; every reader and writer entry point returns that Err before touching storage.
 *
 * <p>As a frame, {@code DataFrame.read} reads an Iceberg table lazily, its position and
 * equality deletes applied: the current metadata and the schema of the snapshot these options select are read at the
 * call, so a location that is not an Iceberg table, an unknown snapshot or time, an unsupported format version, or an
 * unknown column in the scan's projection is an Err then, and the snapshot's files are scanned when a terminal runs:
 * the scan's filter and a later filter skip manifests by their partition summaries and files by their partition values
 * and bounds (a file kept comes back whole), and only the projected columns, or a later {@code select}'s, are read.
 * Without {@link #snapshot} or {@link #asOf}, every terminal reads the snapshot that was current at the call, so a
 * later commit does not change the frame. Its limit keeps the first rows. {@code DataFrame.batches} reads a row group
 * at a time, as {@link IcebergReader#batches} does; a kept batch may hold rows that do not match.
 *
 * <p>{@code DataFrame.write} writes a frame's result as one commit, creating the table on an empty location, and
 * gives the committed version, with {@link #mode} and {@link #backend}, and partitioned by {@link #partitions} on a
 * create or overwrite. The result is streamed batch by batch through {@link IcebergWriter}'s streamed write, one
 * Parquet file open per partition, so no result cap applies. The table's schema is the first batch's.
 *
 * @param snapshot      the snapshot id read (time travel by snapshot), or null for the current snapshot
 * @param asOf          the time read (time travel by time), or null for the current snapshot
 * @param external      whether manifest, data and delete paths may leave the table root
 * @param mode          whether a write appends or overwrites
 * @param partitions    the identity partition columns of a create or overwrite
 * @param maxPartitions the most partitions one write or mutation may produce, at least 1, or null for no cap
 * @param entries       the most plan records and equality-delete keys a read holds, at least 1, or null for no cap
 * @param budget        the most bytes the delete indexes of a read hold, at least 1
 * @param ceiling       the most bytes of metadata a commit publishes, at least 1
 * @param oversized     whether metadata past {@link Limits#METADATA} is read, for recovery
 * @param backend       the backend that reads the current metadata and commits, or null for the default:
 *                      {@link IcebergBackend#locked} on local storage, {@link IcebergBackend#filesystem} on
 *                      any other, each with the default retries ({@link IcebergBackend.Retries#DEFAULTS})
 * @param parquet       how the data and delete files are read and written
 * @param avro          how the manifests and manifest lists are read and written
 * @param summary       properties added to the summary of every snapshot the writer commits (a write, an overwrite or
 *                      a mutation), after the writer's own, such as the watermark a commit covers; none by default. A
 *                      key the writer sets ({@code operation}, and the {@code added-}, {@code deleted-},
 *                      {@code removed-}, {@code changed-} and {@code total-} keys) is INVALID
 * @param sort          the table's sort order, set by every commit when not empty, as Iceberg records it: the order
 *                      becomes the default, reusing an equal order the table has, else added with the next
 *                      {@code order-id}; earlier orders are kept, and rows are not reordered. Empty by default, which
 *                      leaves the table's order as it is. A column the committed schema lacks, a nested column or an
 *                      interval column is INVALID at the commit; a column named twice is INVALID here
 */
public record IcebergOptions(Long snapshot, Instant asOf, boolean external, IcebergWriteMode mode,
        List<String> partitions, Integer maxPartitions, Long entries, long budget, long ceiling,
        boolean oversized,
        IcebergBackend backend, ParquetOptions parquet,
        AvroOptions avro, Map<String, String> summary, List<SortField> sort)
        implements
            Source,
            Sink<Long> {

    /**
     * The prefixes of the summary keys the writer sets itself, after {@code operation}.
     */
    private static final List<String> PREFIXES = List.of("added-", "deleted-", "removed-", "changed-", "total-");

    /**
     * Throws {@link NullPointerException} for a missing mode, partition list, Parquet or Avro options, and copies
     * the partition list.
     *
     * @param snapshot      the snapshot id read, or null
     * @param asOf          the time read, or null
     * @param external      whether manifest, data and delete paths may leave the table root
     * @param mode          whether a write appends or overwrites
     * @param partitions    the identity partition columns of a create or overwrite
     * @param maxPartitions the most partitions one write or mutation may produce, or null
     * @param entries       the most plan records and equality-delete keys a read holds, or null
     * @param budget        the most bytes the delete indexes of a read hold
     * @param ceiling       the most bytes of metadata a commit publishes
     * @param oversized     whether metadata past the read cap is read
     * @param backend       the backend, or null for the default per storage
     * @param parquet       how the data and delete files are read and written
     * @param avro          how the manifests and manifest lists are read and written
     * @param summary       the snapshot summary properties, copied; null for none
     * @param sort          the sort order, copied; null for none
     */
    public IcebergOptions {
        Objects.requireNonNull(mode, "mode");
        partitions = List.copyOf(partitions);
        Objects.requireNonNull(parquet, "parquet");
        Objects.requireNonNull(avro, "avro");
        summary = summary == null ? Map.of() : Map.copyOf(summary);
        sort = sort == null ? List.of() : List.copyOf(sort);
    }

    private static Result<Void, ErrorDetails> least(final String name, final long value) {
        return Result.fail(Kind.INVALID, "IcebergOptions." + name + " must be at least 1 (got " + value + ")");
    }

    /**
     * The defaults.
     *
     * @return the default options
     */
    public static IcebergOptions defaults() {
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
     * Whether every option is in range: {@link #entries} and {@link #maxPartitions} (when set), {@link #budget} and
     * {@link #ceiling} at least 1, and no {@link #summary} key the writer sets. Both {@link #snapshot} and
     * {@link #asOf} may be set: the snapshot id wins.
     *
     * @return Ok, or an Err of kind INVALID naming the first option out of range and its value
     */
    public Result<Void, ErrorDetails> check() {
        if (entries != null && entries < 1) {
            return least("entries", entries);
        }
        if (budget < 1) {
            return least("budget", budget);
        }
        if (ceiling < 1) {
            return least("ceiling", ceiling);
        }
        if (maxPartitions != null && maxPartitions < 1) {
            return least("maxPartitions", maxPartitions);
        }
        for (final var key : summary.keySet()) {
            if (key.equals("operation") || PREFIXES.stream().anyMatch(key::startsWith)) {
                return Result.fail(Kind.INVALID, "IcebergOptions.summary cannot set \"" + key
                        + "\", which the writer sets");
            }
        }
        final var named = new HashSet<String>();
        for (final var field : sort) {
            if (!named.add(field.column())) {
                return Result.fail(Kind.INVALID, "IcebergOptions.sort names column \"" + field.column()
                        + "\" twice");
            }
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

        builder.snapshot = snapshot;
        builder.asOf = asOf;
        builder.external = external;
        builder.mode = mode;
        builder.partitions = partitions;
        builder.maxPartitions = maxPartitions;
        builder.entries = entries;
        builder.budget = budget;
        builder.ceiling = ceiling;
        builder.oversized = oversized;
        builder.backend = backend;
        builder.parquet = parquet;
        builder.avro = avro;
        builder.summary = summary;
        builder.sort = sort;
        return builder;
    }

    /**
     * Builds {@link IcebergOptions}.
     */
    public static final class Builder {

        private Long snapshot = null;
        private Instant asOf = null;
        private boolean external = false;
        private IcebergWriteMode mode = IcebergWriteMode.APPEND;
        private List<String> partitions = List.of();
        private Integer maxPartitions = Limits.PARTITIONS;
        private Long entries = Limits.ROWS;
        // 256 MiB.
        private long budget = 256L << 20;
        private long ceiling = Limits.METADATA;
        private boolean oversized = false;
        // Null: chosen per storage.
        private IcebergBackend backend = null;
        private ParquetOptions parquet = ParquetOptions.defaults();
        // The manifests' codec.
        private AvroOptions avro = AvroOptions.builder().codec(AvroCodec.DEFLATE).build();
        private Map<String, String> summary = Map.of();
        private List<SortField> sort = List.of();

        private Builder() {
        }

        /**
         * Sets {@link IcebergOptions#snapshot}.
         *
         * @param value the snapshot id read, or null for the current snapshot
         * @return this builder
         */
        public Builder snapshot(final Long value) {
            snapshot = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#asOf}.
         *
         * @param value the time read, or null for the current snapshot
         * @return this builder
         */
        public Builder asOf(final Instant value) {
            asOf = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#external}.
         *
         * @param value whether manifest, data and delete paths may leave the table root
         * @return this builder
         */
        public Builder external(final boolean value) {
            external = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#mode}.
         *
         * @param value whether a write appends or overwrites
         * @return this builder
         */
        public Builder mode(final IcebergWriteMode value) {
            mode = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#partitions}.
         *
         * @param value the identity partition columns of a create or overwrite
         * @return this builder
         */
        public Builder partitions(final List<String> value) {
            partitions = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#maxPartitions}.
         *
         * @param value the most partitions one write or mutation may produce, or null for no cap
         * @return this builder
         */
        public Builder maxPartitions(final Integer value) {
            maxPartitions = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#entries}.
         *
         * @param value the most plan records and equality-delete keys a read holds, or null for no cap
         * @return this builder
         */
        public Builder entries(final Long value) {
            entries = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#budget}.
         *
         * @param value the most bytes the delete indexes of a read hold
         * @return this builder
         */
        public Builder budget(final long value) {
            budget = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#ceiling}.
         *
         * @param value the most bytes of metadata a commit publishes
         * @return this builder
         */
        public Builder ceiling(final long value) {
            ceiling = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#oversized}.
         *
         * @param value whether metadata past the read cap is read
         * @return this builder
         */
        public Builder oversized(final boolean value) {
            oversized = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#backend}.
         *
         * @param value the backend, or null for the default per storage
         * @return this builder
         */
        public Builder backend(final IcebergBackend value) {
            backend = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#parquet}.
         *
         * @param value how the data and delete files are read and written
         * @return this builder
         */
        public Builder parquet(final ParquetOptions value) {
            parquet = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#avro}.
         *
         * @param value how the manifests and manifest lists are read and written
         * @return this builder
         */
        public Builder avro(final AvroOptions value) {
            avro = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#summary}.
         *
         * @param value the properties added to the summary of every snapshot committed
         * @return this builder
         */
        public Builder summary(final Map<String, String> value) {
            summary = value;
            return this;
        }

        /**
         * Sets {@link IcebergOptions#sort}.
         *
         * @param value the table's sort order, or empty to leave it as it is
         * @return this builder
         */
        public Builder sort(final List<SortField> value) {
            sort = value;
            return this;
        }

        /**
         * The options.
         *
         * @return the options as set
         */
        public IcebergOptions build() {
            return new IcebergOptions(snapshot, asOf, external, mode, partitions, maxPartitions, entries, budget,
                    ceiling, oversized, backend, parquet, avro, summary, sort);
        }
    }
}
