package com.libdbm.bigdata.storage;

import java.time.Instant;

/**
 * An object, or a directory (common prefix) in a non-recursive listing.
 *
 * @param location  where it is
 * @param size      its size in bytes; 0 for a directory
 * @param modified  when it was last written
 * @param directory whether it is a directory or common prefix rather than an object
 * @param tag       the version of the object the storage gives, such as an S3 {@code ETag}, which changes whenever the
 *                  object is written again; empty for a storage with none, and for a directory
 */
public record Entry(Location location, long size, Instant modified, boolean directory, String tag) {

    /**
     * An object with no version tag.
     *
     * @param location where it is
     * @param size     its size in bytes
     * @param modified when it was last written
     * @return the entry
     */
    public static Entry object(final Location location, final long size, final Instant modified) {
        return object(location, size, modified, "");
    }

    /**
     * An object with a version tag.
     *
     * @param location where it is
     * @param size     its size in bytes
     * @param modified when it was last written
     * @param tag      its version, as the storage gives it; empty for none
     * @return the entry
     */
    public static Entry object(final Location location, final long size, final Instant modified, final String tag) {
        return new Entry(location, size, modified, false, tag);
    }

    /**
     * A directory or common prefix.
     *
     * @param location where it is
     * @param modified when it was last written, or when an object under it was
     * @return the entry
     */
    public static Entry directory(final Location location, final Instant modified) {
        return new Entry(location, 0, modified, true, "");
    }

    /**
     * The entry as text.
     *
     * @return {@code location/} for a directory, {@code location (size bytes)} for an object
     */
    @Override
    public String toString() {
        return directory ? location + "/" : location + " (" + size + " bytes)";
    }
}
