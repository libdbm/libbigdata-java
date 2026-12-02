package org.libdbm.bigdata.storage;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.storage.internal.StorageAccess;

import java.time.Duration;
import java.util.function.Supplier;

/**
 * The storage implementation of {@link StorageAccess}, installed by {@link Location} when it loads.
 */
final class Installer implements StorageAccess {

    @Override
    public Location location(final String scheme, final String authority, final String path) {
        return new Location(scheme, authority, path);
    }

    @Override
    public <T> Result<T, ErrorDetails> lock(final Location location, final Duration timeout,
                                            final Supplier<Result<T, ErrorDetails>> body) {
        return Locks.lock(location, timeout, body);
    }
}
