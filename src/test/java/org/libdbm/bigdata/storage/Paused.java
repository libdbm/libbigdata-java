package org.libdbm.bigdata.storage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

/**
 * A {@link LocalStorage} with its test hook, for tests outside this package.
 */
public final class Paused {

    private Paused() {
    }

    /**
     * A local storage calling {@code pause} at each named step ({@code written}, {@code linked} and {@code synced} in a
     * publish, {@code flush} and {@code synced} in a commit, {@code delete}); it may throw an
     * {@code UncheckedIOException} to fail that step.
     *
     * @param pause called at each step with the location involved
     * @return the storage
     */
    public static LocalStorage storage(final BiConsumer<String, Location> pause) {
        return new LocalStorage(pause);
    }

    /**
     * As {@link #storage(BiConsumer)}, and each directory force that {@code refused} accepts fails, as a directory
     * whose fsync the platform reports failed; the others are forced.
     *
     * @param pause   called at each step with the location involved
     * @param refused whether the force of a directory fails
     * @return the storage
     */
    public static LocalStorage storage(final BiConsumer<String, Location> pause, final Predicate<Path> refused) {
        return new LocalStorage(pause, true, directory -> {
            if (refused.test(directory)) {
                throw new UncheckedIOException(new IOException("Input/output error"));
            }
            LocalStorage.fsync(directory);
        });
    }
}
