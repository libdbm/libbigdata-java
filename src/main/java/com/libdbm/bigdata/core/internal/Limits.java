package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

/**
 * Default safety caps, and their one shared enforcement for every eager read.
 */
public final class Limits {

    /**
     * The largest array the JVM allocates, a few bytes short of {@code Integer.MAX_VALUE}: the one bound of every
     * buffer a reader or writer sizes from its input.
     */
    public static final int ARRAY = Integer.MAX_VALUE - 8;

    /**
     * The microseconds either side of 1970 a timestamp may hold: an ECMAScript {@code Date}'s range, 8.64e18 µs.
     */
    public static final long RANGE = 8_640_000_000_000_000_000L;

    /**
     * The default cap, in rows, on the eager, fully-materializing reads: they stop with {@link Kind#LIMIT} once a
     * result would exceed it, so an accidental full load cannot exhaust memory. Pass null to opt out, or use a
     * streaming read.
     */
    public static final long ROWS = 10_000_000L;

    /**
     * The default cap, in bytes, on the same eager reads: row counts cannot bound memory, since a row may hold a long
     * string or a binary value. Compared against {@code Table.memory()} times {@link #OVERHEAD}.
     */
    public static final long BYTES = 1L << 30;

    /**
     * The multiplier on {@code Table.memory()} at the eager-read byte cap only: object overhead the raw buffer bytes
     * leave out, and the transient duplication while input batches and the concatenated result coexist. Never folded
     * into {@code memory()} itself, which would shift spill thresholds.
     */
    public static final double OVERHEAD = 2.0;

    /**
     * The cap on a file's metadata footer (Parquet FileMetaData, Arrow IPC footer); real footers are tiny.
     */
    public static final long FOOTER = 128L << 20;

    /**
     * The cap on schema nesting depth: Arrow IPC's, checked before the
     * recursive walk allocates fields, and the Avro schema parser's.
     */
    public static final int DEPTH = 100;

    /**
     * The cap on the number of fields in an Arrow IPC schema.
     */
    public static final int FIELDS = 1 << 20;

    /**
     * The cap on one Delta log file (a commit or a checkpoint, which compacts the whole table state).
     */
    public static final long LOG = 1L << 30;

    /**
     * The cap on an Iceberg {@code metadata.json}, which holds only schema and snapshot pointers.
     */
    public static final long METADATA = 128L << 20;

    /**
     * The cap on one Delta deletion-vector payload read into memory.
     */
    public static final long VECTOR = 256L << 20;

    /**
     * The cap on the distinct partitions one write may create: partitioning on a high-cardinality column turns a write
     * into millions of tiny files, almost always by mistake. Pass null to opt out.
     */
    public static final int PARTITIONS = 10_000;

    private Limits() {
    }

    /**
     * Whether raw {@code bytes} exceed {@code cap} once {@link #OVERHEAD} is applied; a null cap is none.
     */
    public static boolean over(final long bytes, final Long cap) {
        return cap != null && bytes * OVERHEAD > cap;
    }

    /**
     * Enforce both eager-read caps in one place: {@link Kind#LIMIT} once the prospective totals {@code rows} and
     * {@code bytes} (the batch about to be added included) would exceed {@code max} rows or the {@code budget} byte
     * cap. {@code label} names the reader in the message. Null caps are none.
     */
    public static Result<Void, ErrorDetails> enforce(final long rows, final long bytes, final Long max,
            final Long budget, final String label) {
        if (max != null && rows > max) {
            return Result.fail(Kind.LIMIT, label + " exceeds maxRows=" + max + "; pass "
                    + "ScanOptions.builder().maxRows(null) to allow it, or read in batches (a reader's batches, "
                    + "SQLEngine.stream) for bounded memory");
        }
        if (over(bytes, budget)) {
            return Result.fail(Kind.LIMIT, label + " exceeds maxBytes=" + budget + "; pass "
                    + "ScanOptions.builder().maxBytes(null) to allow it, or read in batches (a reader's batches, "
                    + "SQLEngine.stream) for bounded memory");
        }
        return Result.ok(null);
    }

    /**
     * Ok when a streaming read's batch {@code size} is at least 1, as every batch reader checks it.
     *
     * @param size the most rows in a batch
     * @return Ok, or an Err of kind INVALID {@code The batch size must be at least 1: <size>}
     */
    public static Result<Void, ErrorDetails> batch(final int size) {
        return size < 1 ? Result.fail(Kind.INVALID, "The batch size must be at least 1: " + size) : Result.ok(null);
    }

    /**
     * The smaller of two caps, null being none.
     */
    public static Long tighter(final Long cap, final Long other) {
        if (cap == null) {
            return other;
        }
        return other == null ? cap : Math.min(cap, other);
    }
}
