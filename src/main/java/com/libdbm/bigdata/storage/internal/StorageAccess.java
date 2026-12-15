package com.libdbm.bigdata.storage.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Location;

import java.time.Duration;
import java.util.function.Supplier;

/**
 * Library-internal operations on the storage package's types. The package is not exported, so callers outside the
 * library cannot reach them.
 */
public interface StorageAccess {

    /**
     * A location of already-checked parts, without validation.
     *
     * @param scheme    a lower-case scheme
     * @param authority the bucket or store name; empty for {@code file}
     * @param path      a normalized local path for {@code file}, otherwise a checked object key
     * @return the location
     */
    Location location(String scheme, String authority, String path);

    /**
     * Runs {@code body} holding an exclusive lock on the local file {@code location} (created if absent): mutual
     * exclusion across processes on a lock-honoring filesystem, and across the threads of this process. Not
     * reentrant.
     *
     * @param location the lock file, on the {@code file} scheme
     * @param timeout  how long to wait for the lock in all; null to wait as long as it takes
     * @param body     what to run while holding the lock
     * @param <T>      the body's value type
     * @return what {@code body} returns, or an Err of kind TIMEOUT when the lock was not acquired in time, or of kind
     * IO when the lock file cannot be opened or locked
     */
    <T> Result<T, ErrorDetails> lock(Location location, Duration timeout, Supplier<Result<T, ErrorDetails>> body);

    /**
     * Takes an exclusive lock on the local file {@code location} (created if absent), as {@link #lock} does, held
     * until the returned hold is closed, from this thread or any other.
     *
     * @param location the lock file, on the {@code file} scheme
     * @param timeout  how long to wait for the lock in all; null to wait as long as it takes
     * @return the hold, or an Err of kind TIMEOUT when the lock was not acquired in time, or of kind IO when the lock
     * file cannot be opened or locked
     */
    Result<Hold, ErrorDetails> hold(Location location, Duration timeout);
}
