package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.internal.Hold;
import com.libdbm.bigdata.storage.internal.StorageAccess;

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

    @Override
    public Result<Hold, ErrorDetails> hold(final Location location, final Duration timeout) {
        return Locks.hold(location, timeout);
    }
}
