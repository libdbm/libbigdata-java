package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.sql.parser.SQLParser;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.TransactionLog;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * How {@link SQLEngine#open} opens an engine: its parameters, with their defaults. A null cap means the default the
 * engine derives: a bounded one unless {@code uncapped} is set.
 *
 * @param mounts               the storages a path in SQL may name, each confined to its root; a relative path resolves against
 *                             the first
 * @param external             true to let a path reach outside its mount's root (never outside the mounted storages):
 *                             {@code allowExternalPaths}
 * @param readOnly             true to refuse every statement that writes: UPDATE, DELETE, INSERT, MERGE, CREATE VIEW and DROP
 *                             VIEW
 * @param create               true to let an INSERT into a path no table holds, missing or an empty directory, create a
 *                             Delta table of its rows; false, the default, refuses it, so a mistyped path makes no table
 * @param lock                 the longest a query waits for an earlier query on the engine before failing with
 *                             {@code Kind.TIMEOUT}, or null to wait as long as it takes
 * @param threshold            the bytes a blocking operator buffers before it spills; 0 keeps everything in memory
 * @param directory            the directory under which the engine's spill session lives, or null for {@code libbigdata-spill}
 *                             under the system temporary directory
 * @param maxOutputRows        the most rows an operator may produce past what it reads (a cross join's pairs, a
 *                             many-to-many join's pairs past one for each probe row, the values an aggregate's DISTINCT sets hold), or null
 *                             for the default; a union, a semi or anti join and a one-to-one join are not held to it
 * @param memory               the bytes all blocking operators may buffer together, or null for the default (1 GiB)
 * @param maxSpillBytes        the bytes of live spill files the engine may hold, or null for the default (32 GiB)
 * @param maxMaterializedRows  the most rows a result that must be held whole (a MERGE source, a CTE or view a
 *                             statement reads more than once) may reach, or null for the library default
 * @param maxMaterializedBytes the most bytes such a result may reach, or null for the library default
 * @param uncapped             true to drop the default output, memory, spill, join-pair, recursion, parse work and planned body caps (spilling stays on):
 *                             set by {@link Builder#unbounded}
 * @param strict               true to make the memory budget a hard ceiling (an oversized request is denied and the operator
 *                             spills) rather than the advisory default
 * @param timeout              the deadline of each query, counted from the call, or null to let queries run to completion
 * @param maxJoinPairs         the most pairs a nested-loop join may compare, or null for the default (100,000,000)
 * @param maxRecursion         the most iterations a recursive CTE (WITH RECURSIVE) may run past its first, or null for the
 *                             default (1,000,000); its rows are bounded by {@code maxOutputRows}
 * @param maxParseWork         the expressions and tables a parse may read for each character of its text (plus 64), past
 *                             which the statement is INVALID, or null for the default (16)
 * @param maxPlannedBodies     the most query bodies (SELECTs, each time one is planned) a statement may plan, past which
 *                             it is LIMIT, or null for the default (100,000)
 * @param clock                the clock a statement's start is read from, which the current-time functions give
 * @param formats              the formats a path in SQL is read and written through: the installed ones by default, or an
 *                             explicit registry ({@link Formats#of}) for tests and embedders
 * @param context              what particular formats need from the caller, passed to them untouched, such as an Iceberg
 *                             backend that reads and commits a table through a catalog
 * @param transactions         the log a session's transaction that writes a lake table commits through, shared by the
 *                             engines that write the same tables, or null for none: such a transaction is then refused
 */
public record EngineOptions(List<Mount> mounts, boolean external, boolean readOnly, boolean create, Duration lock,
        long threshold,
        Path directory, Long maxOutputRows, Long memory, Long maxSpillBytes,
        Long maxMaterializedRows,
        Long maxMaterializedBytes, boolean uncapped, boolean strict, Duration timeout,
        Long maxJoinPairs,
        Long maxRecursion, Long maxParseWork, Long maxPlannedBodies, Clock clock, Formats formats, Context context,
        TransactionLog transactions) {

    /**
     * The default spill threshold, 256 MiB.
     */
    public static final long THRESHOLD = 256L << 20;

    /**
     * The least a spilled partition may hold in memory, 1 MiB.
     */
    public static final long PARTITION = 1L << 20;

    /**
     * The default join pair cap, 100,000,000.
     */
    public static final long PAIRS = 100_000_000L;

    /**
     * The default cap on a recursive CTE's iterations, 1,000,000.
     */
    public static final long RECURSION = 1_000_000L;

    /**
     * The default parse work, 16 expressions and tables read for each character of a statement's text.
     */
    public static final long WORK = SQLParser.WORK;

    /**
     * The default cap on the query bodies a statement plans, 100,000.
     */
    public static final long BODIES = 100_000L;

    /**
     * The default shared memory budget, 1 GiB across all blocking operators.
     */
    public static final long MEMORY = 1L << 30;

    /**
     * The default cap on live spill files, 32 GiB combined on disk.
     */
    public static final long SPILL = 32L << 30;

    /**
     * Checks the components and copies the mounts. Throws {@link IllegalArgumentException} for a negative
     * threshold.
     *
     * @param mounts               the mounted storages
     * @param external             true to allow paths outside a mount's root
     * @param readOnly             true to refuse writes
     * @param create               true to let an INSERT create a table at an empty or missing path
     * @param lock                 the lock timeout, or null
     * @param threshold            the spill threshold in bytes
     * @param directory            the spill directory, or null
     * @param maxOutputRows        the output row cap, or null
     * @param memory               the shared memory budget, or null
     * @param maxSpillBytes        the spill byte cap, or null
     * @param maxMaterializedRows  the materialized row cap, or null
     * @param maxMaterializedBytes the materialized byte cap, or null
     * @param uncapped             true to drop the default caps
     * @param strict               true for a hard memory ceiling
     * @param timeout              the query deadline, or null
     * @param maxJoinPairs         the join pair cap, or null
     * @param maxRecursion         the recursion cap, or null
     * @param maxParseWork         the parse work cap, or null
     * @param maxPlannedBodies     the planned body cap, or null
     * @param clock                the statement clock
     * @param formats              the formats paths are read and written through
     * @param context              what particular formats need from the caller
     * @param transactions         the transaction log, or null
     */
    public EngineOptions {
        mounts = List.copyOf(mounts);
        if (threshold < 0) {
            throw new IllegalArgumentException("A negative spill threshold: " + threshold);
        }
        Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(formats, "formats");
        Objects.requireNonNull(context, "context");
    }

    /**
     * The defaults: the local file system rooted at the working directory, read-only, no lock timeout, a 256 MiB
     * spill threshold, the default caps, no deadline, the system clock in UTC, the installed formats and an empty
     * context.
     *
     * @return the default options
     */
    public static EngineOptions defaults() {
        return builder().build();
    }

    /**
     * The explicit opt-out for offline analytics: the defaults with no output row, memory, spill, join pair, parse work, planned body or
     * recursion cap. Spilling stays on (the 256 MiB threshold), so memory is still relieved to disk.
     *
     * @return the unbounded options
     */
    public static EngineOptions unbounded() {
        return builder().unbounded(true).build();
    }

    /**
     * A builder starting from {@link #defaults}.
     *
     * @return the builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Whether blocking operators spill past the threshold. The shared memory budget applies
     * only then.
     *
     * @return true when the threshold is positive
     */
    public boolean spills() {
        return threshold > 0;
    }

    /**
     * The bytes a spilled partition may hold in memory: the threshold, but never under 1 MiB, so a tiny threshold still
     * lets a partition be processed. Partitioning again eases skew in large partitions; it cannot fit every partition
     * into a few bytes.
     *
     * @return the bytes
     */
    public long partition() {
        return Math.max(threshold, PARTITION);
    }

    /**
     * The shared memory budget in effect: {@code memory}, else {@link #MEMORY} unless {@code uncapped}.
     *
     * @return the bytes, or null for none
     */
    public Long budget() {
        return memory != null ? memory : uncapped ? null : MEMORY;
    }

    /**
     * The cap on live spill files in effect: {@code maxSpillBytes}, else {@link #SPILL} unless {@code uncapped}.
     *
     * @return the bytes, or null for none
     */
    public Long disk() {
        return maxSpillBytes != null ? maxSpillBytes : uncapped ? null : SPILL;
    }

    /**
     * The output row cap in effect: {@code maxOutputRows}, else the library's default of 10,000,000 rows unless
     * {@code uncapped}.
     *
     * @return the cap, or null for none
     */
    public Long rows() {
        return maxOutputRows != null ? maxOutputRows : uncapped ? null : Limits.ROWS;
    }

    /**
     * The join pair cap in effect: {@code maxJoinPairs}, else {@link #PAIRS} unless {@code uncapped}.
     *
     * @return the cap, or null for none
     */
    public Long pairs() {
        return maxJoinPairs != null ? maxJoinPairs : uncapped ? null : PAIRS;
    }

    /**
     * The cap on a recursive CTE's iterations in effect: {@code maxRecursion}, else {@link #RECURSION} unless
     * {@code uncapped}.
     *
     * @return the cap, or null for none
     */
    public Long recursion() {
        return maxRecursion != null ? maxRecursion : uncapped ? null : RECURSION;
    }

    /**
     * The parse work in effect, expressions and tables read for each character of a statement's text:
     * {@code maxParseWork}, else {@link #WORK} unless {@code uncapped}.
     *
     * @return the work, or null for no cap
     */
    public Long work() {
        return maxParseWork != null ? maxParseWork : uncapped ? null : WORK;
    }

    /**
     * The cap on the query bodies a statement plans in effect: {@code maxPlannedBodies}, else {@link #BODIES} unless
     * {@code uncapped}.
     *
     * @return the cap, or null for none
     */
    public Long bodies() {
        return maxPlannedBodies != null ? maxPlannedBodies : uncapped ? null : BODIES;
    }

    /**
     * A builder starting from these options, every setting copied, the settings set on the builder
     * replacing these.
     *
     * @return the builder
     */
    public Builder toBuilder() {
        final var builder = new Builder();
        builder.mounts = mounts;
        builder.external = external;
        builder.readOnly = readOnly;
        builder.create = create;
        builder.lock = lock;
        builder.threshold = threshold;
        builder.directory = directory;
        builder.maxOutputRows = maxOutputRows;
        builder.memory = memory;
        builder.maxSpillBytes = maxSpillBytes;
        builder.maxMaterializedRows = maxMaterializedRows;
        builder.maxMaterializedBytes = maxMaterializedBytes;
        builder.unbounded = uncapped;
        builder.strict = strict;
        builder.timeout = timeout;
        builder.maxJoinPairs = maxJoinPairs;
        builder.maxRecursion = maxRecursion;
        builder.maxParseWork = maxParseWork;
        builder.maxPlannedBodies = maxPlannedBodies;
        builder.clock = clock;
        builder.formats = formats;
        builder.context = context;
        builder.transactions = transactions;
        return builder;
    }

    /**
     * Builds {@link EngineOptions}, starting from the defaults or, by {@link #toBuilder}, from given options.
     */
    public static final class Builder {

        private List<Mount> mounts;
        private boolean external;
        private boolean readOnly = true;
        private boolean create;
        private Duration lock;
        private long threshold = THRESHOLD;
        private Path directory;
        private Long maxOutputRows;
        private Long memory;
        private Long maxSpillBytes;
        private Long maxMaterializedRows;
        private Long maxMaterializedBytes;
        private boolean unbounded;
        private boolean strict;
        private Duration timeout;
        private Long maxJoinPairs;
        private Long maxRecursion;
        private Long maxParseWork;
        private Long maxPlannedBodies;
        private Clock clock = Clock.systemUTC();
        // The installed formats, found at build when none are set: a provider that fails to load fails only the
        // builds that use them.
        private Formats formats;
        private Context context = Context.empty();
        private TransactionLog transactions;

        private Builder() {
        }

        /**
         * Sets the mounted storages.
         *
         * @param value the storages a path may name; a relative path resolves against the first
         * @return this builder
         */
        public Builder mounts(final List<Mount> value) {
            mounts = value;
            return this;
        }

        /**
         * Sets whether a path may reach outside its mount's root.
         *
         * @param value true to allow it
         * @return this builder
         */
        public Builder external(final boolean value) {
            external = value;
            return this;
        }

        /**
         * Sets whether statements that write are refused.
         *
         * @param value true to refuse them
         * @return this builder
         */
        public Builder readOnly(final boolean value) {
            readOnly = value;
            return this;
        }

        /**
         * Sets whether an INSERT into a path no table holds, missing or an empty directory, creates a Delta table of
         * its rows.
         *
         * @param value true to create it
         * @return this builder
         */
        public Builder create(final boolean value) {
            create = value;
            return this;
        }

        /**
         * Sets the lock timeout.
         *
         * @param value the longest a query waits for an earlier one, or null to wait as long as it takes
         * @return this builder
         */
        public Builder lock(final Duration value) {
            lock = value;
            return this;
        }

        /**
         * Sets the spill threshold.
         *
         * @param value the bytes an operator buffers before it spills; 0 keeps everything in memory
         * @return this builder
         */
        public Builder threshold(final long value) {
            threshold = value;
            return this;
        }

        /**
         * Sets the spill directory.
         *
         * @param value the directory, or null for the default
         * @return this builder
         */
        public Builder directory(final Path value) {
            directory = value;
            return this;
        }

        /**
         * Sets the output row cap.
         *
         * @param value the cap, or null for the default
         * @return this builder
         */
        public Builder maxOutputRows(final Long value) {
            maxOutputRows = value;
            return this;
        }

        /**
         * Sets the shared memory budget.
         *
         * @param value the bytes, or null for the default
         * @return this builder
         */
        public Builder memory(final Long value) {
            memory = value;
            return this;
        }

        /**
         * Sets the spill byte cap.
         *
         * @param value the bytes, or null for the default
         * @return this builder
         */
        public Builder maxSpillBytes(final Long value) {
            maxSpillBytes = value;
            return this;
        }

        /**
         * Sets the materialized row cap.
         *
         * @param value the rows, or null for the library default
         * @return this builder
         */
        public Builder maxMaterializedRows(final Long value) {
            maxMaterializedRows = value;
            return this;
        }

        /**
         * Sets the materialized byte cap.
         *
         * @param value the bytes, or null for the library default
         * @return this builder
         */
        public Builder maxMaterializedBytes(final Long value) {
            maxMaterializedBytes = value;
            return this;
        }

        /**
         * Sets whether the default caps are dropped.
         *
         * @param value true to drop them
         * @return this builder
         */
        public Builder unbounded(final boolean value) {
            unbounded = value;
            return this;
        }

        /**
         * Sets whether the memory budget is a hard ceiling.
         *
         * @param value true for a hard ceiling
         * @return this builder
         */
        public Builder strict(final boolean value) {
            strict = value;
            return this;
        }

        /**
         * Sets the query deadline.
         *
         * @param value the time each query may run, or null for none
         * @return this builder
         */
        public Builder timeout(final Duration value) {
            timeout = value;
            return this;
        }

        /**
         * Sets the join pair cap.
         *
         * @param value the pairs, or null for the default
         * @return this builder
         */
        public Builder maxJoinPairs(final Long value) {
            maxJoinPairs = value;
            return this;
        }

        /**
         * Sets the cap on a recursive CTE's iterations.
         *
         * @param value the iterations, or null for the default
         * @return this builder
         */
        public Builder maxRecursion(final Long value) {
            maxRecursion = value;
            return this;
        }

        /**
         * Sets the parse work cap: the expressions and tables a parse may read for each character of its text.
         *
         * @param value the work, or null for the default
         * @return this builder
         */
        public Builder maxParseWork(final Long value) {
            maxParseWork = value;
            return this;
        }

        /**
         * Sets the cap on the query bodies a statement plans.
         *
         * @param value the bodies, or null for the default
         * @return this builder
         */
        public Builder maxPlannedBodies(final Long value) {
            maxPlannedBodies = value;
            return this;
        }

        /**
         * Sets the statement clock.
         *
         * @param value the clock
         * @return this builder
         */
        public Builder clock(final Clock value) {
            clock = value;
            return this;
        }

        /**
         * Sets the formats paths are read and written through.
         *
         * @param value the registry
         * @return this builder
         */
        public Builder formats(final Formats value) {
            formats = value;
            return this;
        }

        /**
         * Sets what particular formats need from the caller.
         *
         * @param value the context, such as one holding an Iceberg backend
         * @return this builder
         */
        public Builder context(final Context value) {
            context = value;
            return this;
        }

        /**
         * Sets the log a session's transaction that writes a lake table commits through.
         *
         * @param value the log, shared by the engines that write the same tables, or null for none
         * @return this builder
         */
        public Builder transactions(final TransactionLog value) {
            transactions = value;
            return this;
        }

        /**
         * The options. Without mounts, the local file system is mounted at the working directory.
         *
         * @return the options as set
         */
        public EngineOptions build() {
            final var mounted = mounts != null ? mounts
                    : List.of(new Mount(new LocalStorage(), Location.parse(".").value()));
            return new EngineOptions(mounted, external, readOnly, create, lock, threshold, directory, maxOutputRows,
                    memory,
                    maxSpillBytes, maxMaterializedRows, maxMaterializedBytes, unbounded, strict, timeout,
                    maxJoinPairs, maxRecursion, maxParseWork, maxPlannedBodies, clock,
                    formats != null ? formats : Formats.installed(),
                    context, transactions);
        }
    }
}
