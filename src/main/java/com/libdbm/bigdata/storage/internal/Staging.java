package com.libdbm.bigdata.storage.internal;

import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.ArrayList;
import java.util.List;

/**
 * Cleanup of what a failed transaction staged.
 */
public final class Staging {

    private Staging() {
    }

    /**
     * Deletes the {@code locations} in {@code storage} that a failed transaction staged (data, manifest and deletion
     * vector files that no committed metadata references). Never throws. The deletion loop is shared, but the policy
     * on a partial failure is the caller's: Delta ignores the result, as best effort, and Iceberg fails when it is
     * non-empty, so a half-cleaned commit is observable rather than silently orphaning files.
     *
     * @param storage   where the files are
     * @param locations the staged files
     * @return each location that could not be removed, with its error; empty when every one was removed
     */
    public static List<String> discard(final Storage storage, final Iterable<Location> locations) {
        final var failed = new ArrayList<String>();
        for (final var location : locations) {
            try {
                final var deleted = storage.delete(location);
                if (!deleted.ok()) {
                    failed.add(location + " (" + deleted.error().kind() + ": " + deleted.error().message() + ")");
                }
            } catch (final RuntimeException error) {
                failed.add(location + " (" + error + ")");
            }
        }
        return failed;
    }
}
