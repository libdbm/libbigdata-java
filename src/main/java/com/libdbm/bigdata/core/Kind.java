package com.libdbm.bigdata.core;

/**
 * What kind of expected failure an {@link ErrorDetails} reports.
 */
public enum Kind {
    /**
     * Another writer committed first; retrying may succeed.
     */
    CONFLICT,

    /**
     * The operation may or may not have taken effect (a commit whose outcome could not be confirmed); staged files
     * must be kept.
     */
    INDETERMINATE,

    /**
     * The location needs manual repair before it can be written. Nothing in this library reports it; it will be
     * removed.
     *
     * @deprecated nothing reports it
     */
    @Deprecated(forRemoval = true)
    BLOCKED,

    /**
     * A configured cap was reached: rows, bytes, partitions, retries.
     */
    LIMIT,

    /**
     * The data does not match the expected schema.
     */
    SCHEMA,

    /**
     * Input is malformed: a corrupt file or table metadata.
     */
    CORRUPT,

    /**
     * Access was refused: a path outside the sandbox, a write to a read-only engine or table.
     */
    DENIED,

    /**
     * An argument or request is not valid (an unknown column, a bad option, SQL that does not parse).
     */
    INVALID,

    /**
     * What was asked for does not exist: a table, file, version or snapshot.
     */
    MISSING,

    /**
     * Valid input this library cannot handle: a table feature, format version or file format it does not implement.
     */
    UNSUPPORTED,

    /**
     * The file system or another resource failed.
     */
    IO,

    /**
     * A deadline passed.
     */
    TIMEOUT,

    /**
     * The caller cancelled the operation.
     */
    CANCELLED;

    /**
     * The lower-case name, as messages write it.
     */
    @Override
    public String toString() {
        return name().toLowerCase();
    }
}
