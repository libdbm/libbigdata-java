package org.libdbm.bigdata.storage;

import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.storage.internal.StorageInternals;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * A child process for the lock tests: holds the lock at {@code args[0]} for {@code args[2]} milliseconds, creating
 * the file {@code args[1]} once it has the lock, so the parent knows when to contend for it.
 */
public final class LockHold {

    private LockHold() {
    }

    /**
     * Holds the lock.
     *
     * @param args the lock path, the signal file, and how long to hold the lock in milliseconds
     */
    static void main(final String[] args) {
        final var held = StorageInternals.access().lock(Location.file(args[0]), null, () -> {
            try {
                Files.createFile(Path.of(args[1]));
                Thread.sleep(Long.parseLong(args[2]));
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
            }
            return Result.ok(null);
        });
        System.exit(held.ok() ? 0 : 1);
    }
}
